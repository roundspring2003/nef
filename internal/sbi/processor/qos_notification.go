package processor

import (
	"context"
	"crypto/subtle"
	"net/http"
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
	pcfSessionID string
	reports      []models.Nef_AsSessQoS_UserPlaneEventReport
}

// FinishQoSSubscription releases allocation events that arrived during creation.
func (p *Processor) FinishQoSSubscription(ctx context.Context, id string) {
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.deleting {
		p.qosMu.Unlock()
		return
	}
	pending := sub.pending
	sub.pending = nil
	sub.ready = true
	data, sessionID := sub.data, sub.pcfSessionID
	p.qosMu.Unlock()

	for _, notification := range pending {
		if notification.pcfSessionID == sessionID {
			if err := postQoSAllocationNotification(ctx, data, notification.reports); err != nil {
				logger.SBILog.Warnf("Forward early PCF QoS notification for subscription %s: %v", id, err)
			}
		}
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
	if sub == nil || sub.deleting || subtle.ConstantTimeCompare([]byte(token), []byte(sub.callbackToken)) != 1 ||
		(sub.pcfSessionID != "" && sub.pcfSessionID != sessionID) {
		p.qosMu.Unlock()
		return openapi.ProblemDetailsDataNotFound("QoS allocation subscription was not found")
	}
	data := sub.data
	reports := qosAllocationReports(notification, data.FlowInfo[0].FlowId)
	if len(reports) == 0 {
		p.qosMu.Unlock()
		return nil
	}
	if !sub.ready {
		if len(sub.pending) == maxPendingQoSNotifications {
			p.qosMu.Unlock()
			return &models.ProblemDetails{
				Status: http.StatusServiceUnavailable,
				Title:  "Too many allocation notifications during QoS subscription creation",
			}
		}
		sub.pending = append(sub.pending, qosAllocationNotification{pcfSessionID: sessionID, reports: reports})
		p.qosMu.Unlock()
		return nil
	}
	p.qosMu.Unlock()

	if err := postQoSAllocationNotification(ctx, data, reports); err != nil {
		logger.SBILog.Warnf("Forward PCF QoS notification for subscription %s: %v", id, err)
		return &models.ProblemDetails{
			Status: http.StatusBadGateway,
			Title:  "Failed to deliver QoS allocation notification to AF",
		}
	}
	return nil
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

func postQoSAllocationNotification(
	ctx context.Context,
	data models.Nef_AsSessQoS_AsSessionWithQoSSubscription,
	reports []models.Nef_AsSessQoS_UserPlaneEventReport,
) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return postNotificationToAf(data.NotificationDestination, &models.Nef_AsSessQoS_UserPlaneNotificationData{
		Transaction:  data.Self,
		EventReports: reports,
	}, ctx)
}
