package processor

import (
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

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
	afID          string
	pcfSessionID  string
	data          models.Nef_AsSessQoS_AsSessionWithQoSSubscription
	deleting      bool
	callbackToken string
	ready         bool
	pending       []qosAllocationNotification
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
	request.Self = p.Config().ServiceUri(factory.ServiceAsSessionWithQoS) +
		"/" + url.PathEscape(afID) + "/subscriptions/" + id
	request.SupportedFeatures = "0"

	p.qosMu.Lock()
	for _, sub := range p.qosSubscriptions {
		if sub.data.UeIpv4Addr == request.UeIpv4Addr &&
			slices.Equal(sub.data.FlowInfo[0].FlowDescriptions, flow.FlowDescriptions) {
			p.qosMu.Unlock()
			return "", nil, openapi.ProblemDetailsForbidden("A QoS subscription already exists for this IPv4 flow",
				"REQUESTED_SERVICE_NOT_AUTHORIZED")
		}
	}
	sub := &qosSubscription{afID: afID, data: request, callbackToken: uuid.NewString()}
	callbackURI := p.Config().ServiceUri(factory.ServiceNefCallback) +
		QoSAllocationCallbackPath + "/" + id + "/" + sub.callbackToken
	p.qosSubscriptions[id] = sub
	p.qosMu.Unlock()

	sessionID, notification, problem, err := p.Consumer().PostAppSessions(qosAppSession(request, profile, callbackURI))

	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	if err != nil || problem != nil || sessionID == "" {
		delete(p.qosSubscriptions, id)
	}
	if err != nil {
		logger.SBILog.Errorf("Create AF QoS PCF session: %v", err)
		return "", nil, openapi.ProblemDetailsSystemFailure("Failed to create PCF application session")
	}
	if problem != nil {
		return "", nil, qosPCFProblem(problem)
	}
	if sessionID == "" {
		return "", nil, openapi.ProblemDetailsSystemFailure("PCF response did not identify the application session")
	}

	sub.pcfSessionID = sessionID
	if notification != nil {
		reports := qosAllocationReports(*notification, flow.FlowId)
		if len(reports) != 0 {
			sub.pending = append(sub.pending, qosAllocationNotification{pcfSessionID: sessionID, reports: reports})
		}
	}
	return id, &request, nil
}

func (p *Processor) ListQoSSubscriptions(afID string) []models.Nef_AsSessQoS_AsSessionWithQoSSubscription {
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	result := make([]models.Nef_AsSessQoS_AsSessionWithQoSSubscription, 0)
	for _, sub := range p.qosSubscriptions {
		if sub.pcfSessionID != "" && sub.afID == afID {
			result = append(result, sub.data)
		}
	}
	return result
}

func (p *Processor) GetQoSSubscription(afID, id string) (
	*models.Nef_AsSessQoS_AsSessionWithQoSSubscription, *models.ProblemDetails,
) {
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.pcfSessionID == "" || sub.afID != afID {
		return nil, openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	result := sub.data
	return &result, nil
}

func (p *Processor) DeleteQoSSubscription(afID, id string) *models.ProblemDetails {
	p.qosMu.Lock()
	sub := p.qosSubscriptions[id]
	if sub == nil || sub.pcfSessionID == "" || sub.afID != afID {
		p.qosMu.Unlock()
		return openapi.ProblemDetailsDataNotFound("QoS subscription was not found")
	}
	if sub.deleting {
		p.qosMu.Unlock()
		return &models.ProblemDetails{
			Status: http.StatusConflict,
			Title:  "QoS subscription deletion is in progress",
		}
	}
	sub.deleting = true
	p.qosMu.Unlock()

	status, problem, err := p.Consumer().DeleteAppSession(sub.pcfSessionID)

	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	if err == nil && (status == http.StatusNoContent || status == http.StatusNotFound) {
		delete(p.qosSubscriptions, id)
		return nil
	}
	sub.deleting = false
	if err != nil {
		logger.SBILog.Errorf("Delete AF QoS PCF session: %v", err)
	}
	return qosPCFProblem(problem)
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
