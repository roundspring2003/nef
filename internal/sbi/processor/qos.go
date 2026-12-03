package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/free5gc/nef/internal/logger"
	"github.com/free5gc/nef/pkg/factory"
	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/models"
	"github.com/free5gc/util/flowdesc"
	"github.com/google/uuid"
)

const QoSAllocationCallbackPath = "/notification/pcf-qos"

const qosMediaComponentNumber = 1

type qosSubscription struct {
	AFID          string                                            `json:"afId"`
	PCFSessionID  string                                            `json:"pcfSessionId"`
	Data          models.Nef_AsSessQoS_AsSessionWithQoSSubscription `json:"data"`
	CallbackToken string                                            `json:"callbackToken"`
	Ready         bool                                              `json:"ready"`
	ResponseSent  bool                                              `json:"-"`
	Pending       []qosAllocationNotification                       `json:"pending,omitempty"`
	Revision      uint64                                            `json:"revision"`
	TerminatedAt  time.Time                                         `json:"terminatedAt,omitempty"`
	Deleting      bool                                              `json:"-"`
	Updating      bool                                              `json:"-"`
}

// CreateQoSSubscription uses the 5GS AF QoS procedure in TS 29.522, clause 4.4.9.
func (p *Processor) CreateQoSSubscription(
	afID string, request models.Nef_AsSessQoS_AsSessionWithQoSSubscription,
) (string, *models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails) {
	if err := validateQoSRequest(request); err != nil {
		return "", nil, openapi.ProblemDetailsMalformedReqSyntax(err.Error())
	}
	flow, err := normalizeQoSFlow(request.FlowInfo)
	if err != nil {
		return "", nil, openapi.ProblemDetailsMalformedReqSyntax(err.Error())
	}
	request.FlowInfo = []models.Nef_FlowInfo{flow}
	profile, ok := p.Config().QoSProfile(request.QosReference)
	if !ok {
		return "", nil, openapi.ProblemDetailsForbidden("QoS reference is not configured", "REQUESTED_SERVICE_NOT_AUTHORIZED")
	}
	id := uuid.NewString()
	collection := p.Config().ServiceUri(factory.ServiceAsSessionWithQoS) + "/" + url.PathEscape(afID)
	request.Self = collection + "/subscriptions/" + id
	request.SupportedFeatures = "0"
	p.qosMu.Lock()
	for _, sub := range p.qosSubscriptions {
		if sub.TerminatedAt.IsZero() && sub.Data.UeIpv4Addr == request.UeIpv4Addr &&
			slices.Equal(sub.Data.FlowInfo[0].FlowDescriptions, flow.FlowDescriptions) {
			p.qosMu.Unlock()
			return "", nil, openapi.ProblemDetailsForbidden(
				"A QoS subscription already exists for this IPv4 flow", "REQUESTED_SERVICE_NOT_AUTHORIZED")
		}
	}
	sub := &qosSubscription{AFID: afID, Data: request, CallbackToken: uuid.NewString(), Revision: 1}
	callbackURI := p.qosCallbackURI(id, sub)
	p.qosSubscriptions[id] = sub
	p.qosMu.Unlock()
	sessionID, notification, problem, err := p.Consumer().PostAppSessions(qosAppSession(request, profile, callbackURI))
	p.qosMu.Lock()
	if err != nil || problem != nil || sessionID == "" {
		delete(p.qosSubscriptions, id)
		p.qosMu.Unlock()
		if err != nil {
			return "", nil, openapi.ProblemDetailsSystemFailure("Failed to create PCF application session")
		}
		if problem != nil {
			return "", nil, qosPCFProblem(problem)
		}
		return "", nil, openapi.ProblemDetailsSystemFailure("PCF response did not identify the application session")
	}
	sub.PCFSessionID = sessionID
	if notification != nil {
		sub.Pending = append(sub.Pending, qosAllocationNotification{PCFSessionID: sessionID, Notification: *notification})
	}
	err = p.saveQoSStateLocked()
	if err != nil {
		delete(p.qosSubscriptions, id)
	}
	p.qosMu.Unlock()
	if err != nil {
		if _, _, cleanupErr := p.Consumer().DeleteAppSession(sessionID); cleanupErr != nil {
			logger.SBILog.Warnf("Clean up unpersisted QoS session: %v", cleanupErr)
		}
		return "", nil, qosStorageProblem(err)
	}
	return id, &request, nil
}

func (p *Processor) ListQoSSubscriptions(afID string) []models.Nef_AsSessQoS_AsSessionWithQoSSubscription {
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	result := make([]models.Nef_AsSessQoS_AsSessionWithQoSSubscription, 0)
	for _, sub := range p.qosSubscriptions {
		if sub.PCFSessionID != "" && sub.AFID == afID && sub.TerminatedAt.IsZero() {
			result = append(result, sub.Data)
		}
	}
	return result
}

func (p *Processor) GetQoSSubscription(
	afID, id string,
) (*models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails) {
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.PCFSessionID == "" || sub.AFID != afID || !sub.TerminatedAt.IsZero() {
		return nil, openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	result := sub.Data
	return &result, nil
}

func (p *Processor) DeleteQoSSubscription(afID, id string) *models.ProblemDetails {
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.PCFSessionID == "" || sub.AFID != afID {
		p.qosMu.Unlock()
		return openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	if !sub.TerminatedAt.IsZero() {
		p.qosMu.Unlock()
		return nil
	}
	if sub.Deleting || sub.Updating {
		p.qosMu.Unlock()
		return &models.ProblemDetails{Status: 409, Title: "QoS subscription change is in progress"}
	}
	sub.Deleting = true
	p.qosMu.Unlock()
	status, problem, err := p.Consumer().DeleteAppSession(sub.PCFSessionID)
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	sub.Deleting = false
	if err != nil || (status != 204 && status != 404) {
		return qosPCFProblem(problem)
	}
	sub.TerminatedAt = time.Now()
	canceled := make(map[string]*qosDelivery)
	for key, job := range p.qosDeliveries {
		if job.SubscriptionID == id {
			canceled[key] = job
			delete(p.qosDeliveries, key)
		}
	}
	if err = p.saveQoSStateLocked(); err != nil {
		sub.TerminatedAt = time.Time{}
		for key, job := range canceled {
			p.qosDeliveries[key] = job
		}
		return qosStorageProblem(err)
	}
	return nil
}

func (p *Processor) UpdateQoSSubscription(
	afID, id string, request models.Nef_AsSessQoS_AsSessionWithQoSSubscription,
) (*models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails) {
	return p.updateQoSSubscription(afID, id, request, nil)
}

func (p *Processor) PatchQoSSubscription(
	afID, id string, patch []byte,
) (*models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails) {
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.AFID != afID || sub.PCFSessionID == "" || !sub.TerminatedAt.IsZero() {
		p.qosMu.Unlock()
		return nil, openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	data, revision := sub.Data, sub.Revision
	p.qosMu.Unlock()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(patch, &fields); err != nil || fields == nil {
		return nil, openapi.ProblemDetailsMalformedReqSyntax("A merge-patch object is required")
	}
	allowed := make(map[string]bool)
	schema := reflect.TypeFor[models.Nef_AsSessQoS_AsSessionWithQoSSubscriptionPatch]()
	for i := 0; i < schema.NumField(); i++ {
		allowed[strings.Split(schema.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return nil, openapi.ProblemDetailsSystemFailure("Encode QoS subscription")
	}
	var merged map[string]json.RawMessage
	if err = json.Unmarshal(encoded, &merged); err != nil {
		return nil, openapi.ProblemDetailsSystemFailure("Decode QoS subscription")
	}
	for field, value := range fields {
		if !allowed[field] {
			return nil, openapi.ProblemDetailsMalformedReqSyntax("Unsupported QoS patch field: " + field)
		}
		if string(value) == "null" {
			delete(merged, field)
		} else {
			merged[field] = value
		}
	}
	encoded, err = json.Marshal(merged)
	if err != nil {
		return nil, openapi.ProblemDetailsMalformedReqSyntax("Invalid QoS patch")
	}
	// Unmarshal into a zero value so a deleted required field does not retain its old value.
	var candidate models.Nef_AsSessQoS_AsSessionWithQoSSubscription
	if err = json.Unmarshal(encoded, &candidate); err != nil {
		return nil, openapi.ProblemDetailsMalformedReqSyntax("Invalid QoS patch")
	}
	return p.updateQoSSubscription(afID, id, candidate, &revision)
}

func (p *Processor) updateQoSSubscription(
	afID, id string, request models.Nef_AsSessQoS_AsSessionWithQoSSubscription, revision *uint64,
) (*models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails) {
	if err := validateQoSRequest(request); err != nil {
		return nil, openapi.ProblemDetailsMalformedReqSyntax(err.Error())
	}
	flow, err := normalizeQoSFlow(request.FlowInfo)
	if err != nil {
		return nil, openapi.ProblemDetailsMalformedReqSyntax(err.Error())
	}
	request.FlowInfo = []models.Nef_FlowInfo{flow}
	profile, ok := p.Config().QoSProfile(request.QosReference)
	if !ok {
		return nil, openapi.ProblemDetailsForbidden("QoS reference is not configured", "REQUESTED_SERVICE_NOT_AUTHORIZED")
	}
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.AFID != afID || sub.PCFSessionID == "" || !sub.TerminatedAt.IsZero() {
		p.qosMu.Unlock()
		return nil, openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	if sub.Deleting || sub.Updating || !sub.Ready || (revision != nil && sub.Revision != *revision) {
		p.qosMu.Unlock()
		return nil, &models.ProblemDetails{Status: 409, Title: "QoS subscription change is in progress"}
	}
	old := sub.Data
	if request.UeIpv4Addr != old.UeIpv4Addr || request.IpDomain != old.IpDomain ||
		request.Dnn != old.Dnn || !reflect.DeepEqual(request.Snssai, old.Snssai) {
		p.qosMu.Unlock()
		return nil, openapi.ProblemDetailsMalformedReqSyntax("A QoS update cannot change its UE session")
	}
	for key, other := range p.qosSubscriptions {
		if key != id && other.TerminatedAt.IsZero() && other.Data.UeIpv4Addr == request.UeIpv4Addr &&
			slices.Equal(other.Data.FlowInfo[0].FlowDescriptions, flow.FlowDescriptions) {
			p.qosMu.Unlock()
			return nil, &models.ProblemDetails{Status: 409, Title: "A QoS subscription already exists for this flow"}
		}
	}
	request.Self = old.Self
	request.SupportedFeatures = old.SupportedFeatures
	if reflect.DeepEqual(old, request) {
		p.qosMu.Unlock()
		return &request, nil
	}
	sub.Updating = true
	sub.Ready = false
	sub.ResponseSent = false
	sessionID := sub.PCFSessionID
	callbackURI := p.qosCallbackURI(id, sub)
	p.qosMu.Unlock()
	update, err := qosAppSessionUpdate(old, request, profile, callbackURI)
	var result *models.Pcf_PolAuth_AppSessionContext
	var problem *models.ProblemDetails
	if err == nil {
		result, problem, err = p.Consumer().PatchAppSession(sessionID, update)
	}
	p.qosMu.Lock()
	sub.Updating = false
	if !sub.TerminatedAt.IsZero() {
		sub.Ready = true
		p.qosMu.Unlock()
		return nil, &models.ProblemDetails{Status: 409, Title: "QoS session terminated during update"}
	}
	if err != nil || problem != nil {
		sub.Ready = true
		p.qosMu.Unlock()
		p.FinishQoSSubscription(context.Background(), id)
		return nil, qosPCFProblem(problem)
	}
	sub.Data = request
	sub.Revision++
	if result != nil && result.EvsNotif != nil {
		sub.Pending = append(sub.Pending, qosAllocationNotification{PCFSessionID: sessionID, Notification: *result.EvsNotif})
	}
	if err = p.saveQoSStateLocked(); err != nil {
		sub.Data = old
		sub.Revision--
		sub.Ready = true
		p.qosMu.Unlock()
		oldProfile, exists := p.Config().QoSProfile(old.QosReference)
		if exists {
			rollback, buildErr := qosAppSessionUpdate(request, old, oldProfile, callbackURI)
			if buildErr == nil {
				var rollbackProblem *models.ProblemDetails
				_, rollbackProblem, buildErr = p.Consumer().PatchAppSession(sessionID, rollback)
				if rollbackProblem != nil {
					buildErr = fmt.Errorf("PCF rollback rejected: %v", rollbackProblem)
				}
			}
			if buildErr != nil {
				logger.SBILog.Errorf("Rollback unpersisted QoS update: %v", buildErr)
			}
		}
		return nil, qosStorageProblem(err)
	}
	p.qosMu.Unlock()
	return &request, nil
}

func qosAppSessionUpdate(
	old, request models.Nef_AsSessQoS_AsSessionWithQoSSubscription, profile factory.QoSProfile, callbackURI string,
) (*models.Pcf_PolAuth_AppSessionContextUpdateData, error) {
	candidate := qosAppSession(request, profile, callbackURI).AscReqData
	encoded, err := json.Marshal(candidate.MedComponents["1"])
	if err != nil {
		return nil, err
	}
	var component models.Pcf_PolAuth_MediaComponentRm
	if err = json.Unmarshal(encoded, &component); err != nil {
		return nil, err
	}
	for _, flow := range old.FlowInfo {
		key := strconv.Itoa(int(flow.FlowId))
		if _, exists := component.MedSubComps[key]; !exists {
			component.MedSubComps[key] = nil
		}
	}
	return &models.Pcf_PolAuth_AppSessionContextUpdateData{
		MedComponents: map[string]*models.Pcf_PolAuth_MediaComponentRm{"1": &component},
		ServInfStatus: models.Pcf_PolAuth_ServiceInfoStatus_FINAL,
		EvSubsc: &models.Pcf_PolAuth_EventsSubscReqDataRm{
			Events: candidate.EvSubsc.Events, NotifUri: candidate.EvSubsc.NotifUri,
		},
	}, nil
}

func qosPCFProblem(problem *models.ProblemDetails) *models.ProblemDetails {
	if problem != nil && problem.Status >= http.StatusBadRequest && problem.Status < 600 {
		return problem
	}
	return openapi.ProblemDetailsSystemFailure("PCF did not return a valid response")
}

func validateQoSRequest(request models.Nef_AsSessQoS_AsSessionWithQoSSubscription) error {
	ip, err := netip.ParseAddr(request.UeIpv4Addr)
	if err != nil || !ip.Is4() || ip.IsUnspecified() || ip.IsMulticast() {
		return fmt.Errorf("ueIpv4Addr must be a valid unicast IPv4 address")
	}
	if request.QosReference == "" {
		return fmt.Errorf("qosReference is required")
	}
	notification, err := url.Parse(request.NotificationDestination)
	if err != nil || notification.Hostname() == "" || notification.User != nil ||
		(notification.Scheme != "http" && notification.Scheme != "https") {
		return fmt.Errorf("notificationDestination must be an absolute HTTP or HTTPS URL")
	}
	if request.UeIpv6Addr != "" || request.MacAddr != "" || request.ExterAppId != "" ||
		len(request.EthFlowInfo) != 0 || len(request.EnEthFlowInfo) != 0 ||
		len(request.AltQoSReferences) != 0 || len(request.AltQosReqs) != 0 ||
		request.UsageThreshold != nil || request.SponsorInfo != nil || request.QosMonInfo != nil ||
		request.TscQosReq != nil || request.WebsockNotifConfig != nil || len(request.Events) != 0 ||
		request.DisUeNotif || request.DirectNotifInd || request.RequestTestNotification {
		return fmt.Errorf("only an IPv4 subscription with a configured QoS reference and explicit IP filters is supported")
	}
	return nil
}

func normalizeQoSFlow(flows []models.Nef_FlowInfo) (models.Nef_FlowInfo, error) {
	if len(flows) != 1 || flows[0].FlowId < 0 || len(flows[0].FlowDescriptions) != 2 {
		return models.Nef_FlowInfo{}, fmt.Errorf("flowInfo must contain one flow with an uplink and a downlink filter")
	}
	descriptions := make([]string, 2)
	for _, description := range flows[0].FlowDescriptions {
		fields := strings.Fields(strings.ToLower(description))
		if len(fields) < 2 || fields[0] != "permit" || (fields[1] != "in" && fields[1] != "out") {
			return models.Nef_FlowInfo{}, fmt.Errorf("flowDescriptions must contain one permit in and one permit out IP filter")
		}
		direction := fields[1]
		index := 0
		if direction == "out" {
			index = 1
		}
		if descriptions[index] != "" {
			return models.Nef_FlowInfo{}, fmt.Errorf("flowDescriptions must contain one permit in and one permit out IP filter")
		}

		// The shared IPFilterRule decoder accepts only "out".
		fields[1] = "out"
		rule, err := flowdesc.Decode(strings.Join(fields, " "))
		if err != nil {
			return models.Nef_FlowInfo{}, fmt.Errorf("invalid flowDescriptions: %w", err)
		}
		normalized, err := flowdesc.Encode(rule)
		if err != nil || len(strings.Fields(normalized)) != len(fields) {
			return models.Nef_FlowInfo{}, fmt.Errorf("flowDescriptions contain an unsupported IP filter")
		}
		descriptions[index] = "permit " + direction + strings.TrimPrefix(normalized, "permit out")
	}
	return models.Nef_FlowInfo{FlowId: flows[0].FlowId, FlowDescriptions: descriptions}, nil
}

func qosAppSession(
	request models.Nef_AsSessQoS_AsSessionWithQoSSubscription, profile factory.QoSProfile, callbackURI string,
) *models.Pcf_PolAuth_AppSessionContext {
	flow := request.FlowInfo[0]
	return &models.Pcf_PolAuth_AppSessionContext{
		AscReqData: &models.Pcf_PolAuth_AppSessionContextReqData{
			UeIpv4:    request.UeIpv4Addr,
			IpDomain:  request.IpDomain,
			Dnn:       request.Dnn,
			SliceInfo: request.Snssai,
			NotifUri:  callbackURI,
			EvSubsc: &models.Pcf_PolAuth_EventsSubscReqData{
				NotifUri: callbackURI,
				Events: []models.Pcf_PolAuth_AfEventSubscription{
					{Event: models.Pcf_PolAuth_AfEvent_SUCCESSFUL_RESOURCES_ALLOCATION},
					{Event: models.Pcf_PolAuth_AfEvent_FAILED_RESOURCES_ALLOCATION},
				},
			},
			SuppFeat:      "0",
			ServInfStatus: models.Pcf_PolAuth_ServiceInfoStatus_FINAL,
			MedComponents: map[string]models.Pcf_PolAuth_MediaComponent{
				"1": {
					MedCompN:     qosMediaComponentNumber,
					MedType:      models.Pcf_PolAuth_MediaType_VIDEO,
					FStatus:      models.Pcf_PolAuth_FlowStatus_ENABLED,
					QosReference: request.QosReference,
					MirBwUl:      fmt.Sprintf("%d Kbps", profile.GBRULKbps),
					MirBwDl:      fmt.Sprintf("%d Kbps", profile.GBRDLKbps),
					MarBwUl:      fmt.Sprintf("%d Kbps", profile.MBRULKbps),
					MarBwDl:      fmt.Sprintf("%d Kbps", profile.MBRDLKbps),
					MedSubComps: map[string]models.Pcf_PolAuth_MediaSubComponent{
						strconv.Itoa(int(flow.FlowId)): {
							FNum:   flow.FlowId,
							FDescs: flow.FlowDescriptions,
						},
					},
				},
			},
		},
	}
}

func (p *Processor) qosCallbackURI(id string, sub *qosSubscription) string {
	return p.Config().ServiceUri(factory.ServiceNefCallback) + QoSAllocationCallbackPath +
		"/" + id + "/" + sub.CallbackToken
}
