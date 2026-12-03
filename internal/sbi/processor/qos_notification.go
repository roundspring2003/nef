package processor

import (
	"context"
	"crypto/subtle"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/free5gc/nef/internal/logger"
	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/models"
)

const maxPendingQoSNotifications = 8

type qosAllocationNotification struct {
	PCFSessionID string                                `json:"pcfSessionId"`
	Notification models.Pcf_PolAuth_EventsNotification `json:"notification"`
}

func (p *Processor) FinishQoSSubscription(ctx context.Context, id string) {
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.Deleting || sub.Updating {
		p.qosMu.Unlock()
		return
	}
	sub.ResponseSent = true
	pending, wasReady := sub.Pending, sub.Ready
	sequence := p.qosSequence
	sub.Pending = nil
	sub.Ready = true
	var jobs []string
	for _, notification := range pending {
		if notification.PCFSessionID != sub.PCFSessionID || !sub.TerminatedAt.IsZero() {
			continue
		}
		reports := qosReportsForSubscription(notification.Notification, sub.Data)
		job, problem := p.prepareQoSNotificationLocked(id, sub, reports, false)
		if problem != nil {
			for _, key := range jobs {
				delete(p.qosDeliveries, key)
			}
			p.qosSequence = sequence
			sub.Pending = pending
			sub.Ready = wasReady
			p.qosMu.Unlock()
			logger.SBILog.Warnf("Queue early QoS notification: %s", problem.Title)
			return
		}
		if job != "" {
			jobs = append(jobs, job)
		}
	}
	if err := p.saveQoSStateLocked(); err != nil {
		for _, key := range jobs {
			delete(p.qosDeliveries, key)
		}
		p.qosSequence = sequence
		sub.Pending = pending
		sub.Ready = wasReady
		p.qosMu.Unlock()
		logger.SBILog.Errorf("Save QoS subscription readiness: %v", err)
		return
	}
	p.qosMu.Unlock()
	for _, job := range jobs {
		p.deliverQoSNotification(ctx, job)
	}
}

func (p *Processor) QoSAllocationNotification(
	ctx context.Context, id, token string, notification models.Pcf_PolAuth_EventsNotification,
) *models.ProblemDetails {
	sessionID := qosNotificationSessionID(notification.EvSubsUri)
	if sessionID == "" || len(notification.EvNotifs) == 0 {
		return openapi.ProblemDetailsMalformedReqSyntax("evSubsUri and evNotifs must identify the PCF event subscription")
	}
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.Deleting || !sub.TerminatedAt.IsZero() ||
		subtle.ConstantTimeCompare([]byte(token), []byte(sub.CallbackToken)) != 1 ||
		(sub.PCFSessionID != "" && sub.PCFSessionID != sessionID) {
		p.qosMu.Unlock()
		return openapi.ProblemDetailsDataNotFound("QoS allocation subscription was not found")
	}
	if !sub.Ready {
		if len(sub.Pending) >= maxPendingQoSNotifications {
			p.qosMu.Unlock()
			return &models.ProblemDetails{Status: 503, Title: "Too many pending allocation notifications"}
		}
		old := sub.Pending
		sub.Pending = append(sub.Pending, qosAllocationNotification{PCFSessionID: sessionID, Notification: notification})
		if err := p.saveQoSStateLocked(); err != nil {
			sub.Pending = old
			p.qosMu.Unlock()
			return qosStorageProblem(err)
		}
		p.qosMu.Unlock()
		return nil
	}
	reports := qosReportsForSubscription(notification, sub.Data)
	job, problem := p.enqueueQoSNotificationLocked(id, sub, reports, false)
	p.qosMu.Unlock()
	if problem != nil {
		return problem
	}
	if job != "" {
		p.deliverQoSNotification(ctx, job)
	}
	return nil
}

func qosReportsForSubscription(
	notification models.Pcf_PolAuth_EventsNotification, data models.Nef_AsSessQoS_AsSessionWithQoSSubscription,
) []models.Nef_AsSessQoS_UserPlaneEventReport {
	var reports []models.Nef_AsSessQoS_UserPlaneEventReport
	for _, flow := range data.FlowInfo {
		reports = append(reports, qosAllocationReports(notification, flow.FlowId)...)
	}
	return reports
}

func qosTerminationSessionID(resourceURI string) string {
	uri, err := url.Parse(resourceURI)
	if err != nil {
		return ""
	}
	_, id, ok := strings.Cut("/"+strings.TrimLeft(uri.Path, "/"), "/app-sessions/")
	if !ok || id == "" || strings.Contains(id, "/") {
		return ""
	}
	return id
}

func (p *Processor) QoSTerminationNotification(
	id, token string, notification models.Pcf_PolAuth_TerminationInfo,
) *models.ProblemDetails {
	sessionID := qosTerminationSessionID(notification.ResUri)
	validCause := slices.Contains([]models.Pcf_PolAuth_TerminationCause{
		models.Pcf_PolAuth_TerminationCause_ALL_SDF_DEACTIVATION,
		models.Pcf_PolAuth_TerminationCause_PDU_SESSION_TERMINATION,
		models.Pcf_PolAuth_TerminationCause_PS_TO_CS_HO,
		models.Pcf_PolAuth_TerminationCause_INSUFFICIENT_SERVER_RESOURCES,
		models.Pcf_PolAuth_TerminationCause_INSUFFICIENT_QOS_FLOW_RESOURCES,
		models.Pcf_PolAuth_TerminationCause_SPONSORED_DATA_CONNECTIVITY_DISALLOWED,
	}, notification.TermCause)
	if sessionID == "" || !validCause {
		return openapi.ProblemDetailsMalformedReqSyntax("resUri and a valid termCause are required")
	}
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	sub := p.qosSubscriptions[id]
	if sub == nil || subtle.ConstantTimeCompare([]byte(token), []byte(sub.CallbackToken)) != 1 ||
		(sub.PCFSessionID != "" && sub.PCFSessionID != sessionID) {
		return openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	if !sub.TerminatedAt.IsZero() {
		return nil
	}
	oldSessionID := sub.PCFSessionID
	sub.PCFSessionID = sessionID
	sub.TerminatedAt = time.Now()
	var flows []int32
	for _, flow := range sub.Data.FlowInfo {
		flows = append(flows, flow.FlowId)
	}
	_, problem := p.enqueueQoSNotificationLocked(id, sub, []models.Nef_AsSessQoS_UserPlaneEventReport{{
		Event: models.Nef_AsSessQoS_UserPlaneEvent_SESSION_TERMINATION, FlowIds: flows,
	}}, true)
	if problem != nil {
		sub.TerminatedAt = time.Time{}
		sub.PCFSessionID = oldSessionID
	}
	return problem
}

func qosNotificationSessionID(subscriptionURI string) string {
	uri, err := url.Parse(subscriptionURI)
	if err != nil {
		return ""
	}
	const prefix = "/npcf-policyauthorization/v1/app-sessions/"
	_, tail, ok := strings.Cut(uri.Path, prefix)
	if !ok {
		return ""
	}
	id, ok := strings.CutSuffix(tail, "/events-subscription")
	if !ok || strings.Contains(id, "/") {
		return ""
	}
	return id
}

func qosAllocationReports(
	notification models.Pcf_PolAuth_EventsNotification, flowID int32,
) []models.Nef_AsSessQoS_UserPlaneEventReport {
	var reports []models.Nef_AsSessQoS_UserPlaneEventReport
	for _, event := range notification.EvNotifs {
		var allocationInfo []models.Pcf_PolAuth_ResourcesAllocationInfo
		switch event.Event {
		case models.Pcf_PolAuth_AfEvent_SUCCESSFUL_RESOURCES_ALLOCATION:
			allocationInfo = notification.SuccResourcAllocReports
		case models.Pcf_PolAuth_AfEvent_FAILED_RESOURCES_ALLOCATION:
			allocationInfo = notification.FailedResourcAllocReports
		default:
			continue
		}

		if len(event.Flows) != 0 && !qosAllocationIncludesFlow(event.Flows, flowID) {
			continue
		}
		matchesAllocation := slices.ContainsFunc(allocationInfo, func(info models.Pcf_PolAuth_ResourcesAllocationInfo) bool {
			return qosAllocationIncludesFlow(info.Flows, flowID)
		})
		if len(allocationInfo) != 0 && !matchesAllocation {
			continue
		}
		reports = append(reports, models.Nef_AsSessQoS_UserPlaneEventReport{
			Event:   models.Nef_AsSessQoS_UserPlaneEvent(event.Event),
			FlowIds: []int32{flowID},
		})
	}
	return reports
}

func qosAllocationIncludesFlow(flows []models.Pcf_PolAuth_Flows, flowID int32) bool {
	return len(flows) == 0 || slices.ContainsFunc(flows, func(flow models.Pcf_PolAuth_Flows) bool {
		return flow.MedCompN == qosMediaComponentNumber && (len(flow.FNums) == 0 || slices.Contains(flow.FNums, flowID))
	})
}
