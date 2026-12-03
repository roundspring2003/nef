package sbi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nefcontext "github.com/free5gc/nef/internal/context"
	"github.com/free5gc/nef/internal/sbi/consumer"
	"github.com/free5gc/nef/internal/sbi/notifier"
	"github.com/free5gc/nef/internal/sbi/processor"
	"github.com/free5gc/nef/pkg/app"
	"github.com/free5gc/nef/pkg/factory"
	"github.com/free5gc/openapi/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const qosSubscriptionBody = `{
    "ueIpv4Addr": "10.60.0.10",
    "dnn": "internet",
    "snssai": {"sst": 1, "sd": "010203"},
    "notificationDestination": "http://af.example.test/qos",
    "qosReference": "video-gbr",
    "flowInfo": [{
        "flowId": 7,
        "flowDescriptions": [
            "permit out 6 from 192.0.2.10 5201 to 10.60.0.10",
            "permit in 6 from 10.60.0.10 to 192.0.2.10 5201"
        ]
    }]
}`

type qosTestNEF struct {
	app.App
	cfg      *factory.Config
	ctx      *nefcontext.NefContext
	consumer *consumer.Consumer
	notifier *notifier.Notifier
	proc     *processor.Processor
}

func (n *qosTestNEF) Config() *factory.Config         { return n.cfg }
func (n *qosTestNEF) Context() *nefcontext.NefContext { return n.ctx }
func (n *qosTestNEF) Consumer() *consumer.Consumer    { return n.consumer }
func (n *qosTestNEF) Notifier() *notifier.Notifier    { return n.notifier }
func (n *qosTestNEF) Processor() *processor.Processor { return n.proc }

func newQoSTestServer(t *testing.T, pcfURI string, profiles map[string]factory.QoSProfile) *Server {
	t.Helper()
	server, _ := newQoSTestServerWithState(t, pcfURI, profiles, "")
	return server
}

func newQoSTestServerWithState(
	t *testing.T, pcfURI string, profiles map[string]factory.QoSProfile, state string,
) (*Server, func()) {
	t.Helper()
	n := &qosTestNEF{cfg: &factory.Config{
		Configuration: &factory.Configuration{
			Sbi:          &factory.Sbi{Scheme: "http", RegisterIPv4: "127.0.0.5", BindingIPv4: "127.0.0.5", Port: 8000},
			ServiceList:  []factory.Service{{ServiceName: factory.ServiceAsSessionWithQoS}},
			QoSProfiles:  profiles,
			QoSStateFile: state,
		},
	}}
	var err error
	n.ctx, err = nefcontext.NewContext(n)
	require.NoError(t, err)
	n.ctx.SetPcfPaUri(pcfURI)
	n.consumer, err = consumer.NewConsumer(n)
	require.NoError(t, err)
	n.notifier, err = notifier.NewNotifier(true)
	require.NoError(t, err)
	n.proc, err = processor.NewProcessor(n)
	require.NoError(t, err)
	server, err := NewServer(n, "")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	n.proc.StartQoSWorker(ctx, &wg)
	stop := func() { cancel(); wg.Wait() }
	t.Cleanup(stop)
	return server, stop
}

func newQoSPCFServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func sendQoSRequest(server *Server, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.router.ServeHTTP(recorder, req)
	return recorder
}

func TestQoSProfileSampleConfig(t *testing.T) {
	cfg, err := factory.ReadConfig("../../config/nefcfg.yaml")
	require.NoError(t, err)
	require.True(t, cfg.HasQoSProfiles())
	profile, ok := cfg.QoSProfile("video-gbr")
	require.True(t, ok)
	require.EqualValues(t, 2000, profile.GBRDLKbps)
}

func TestQoSSubscriptionLifecycle(t *testing.T) {
	const appSessionsPath = "/npcf-policyauthorization/v1/app-sessions"
	created := make(chan models.Pcf_PolAuth_AppSessionContext, 1)
	var deleteCalls atomic.Int32
	pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == appSessionsPath:
			var request models.Pcf_PolAuth_AppSessionContext
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode PCF request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			select {
			case created <- request:
			default:
				t.Error("received an unexpected second PCF create")
			}
			w.Header().Set("Location", "http://"+r.Host+appSessionsPath+"/pcf-1")
			w.WriteHeader(http.StatusCreated)
			_, err := fmt.Fprint(w, "{}")
			assert.NoError(t, err)
		case r.Method == http.MethodPost && r.URL.Path == appSessionsPath+"/pcf-1/delete":
			if deleteCalls.Add(1) == 1 {
				w.WriteHeader(http.StatusInternalServerError)
				_, err := fmt.Fprint(w, `{"cause":"SYSTEM_FAILURE"}`)
				assert.NoError(t, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected PCF request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))

	server := newQoSTestServer(t, pcf.URL, map[string]factory.QoSProfile{
		"video-gbr": {GBRULKbps: 1000, GBRDLKbps: 2000, MBRULKbps: 3000, MBRDLKbps: 4000},
	})
	collection := factory.AsSessionWithQoSResUriPrefix + "/af-a/subscriptions"
	reader := sendQoSRequest(server, http.MethodGet, collection, "")
	require.JSONEq(t, "[]", reader.Body.String())

	response := sendQoSRequest(server, http.MethodPost, collection, qosSubscriptionBody)
	require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
	location := response.Header().Get("Location")
	require.Regexp(t, "^http://127[.]0[.]0[.]5:8000"+collection+"/[a-f0-9-]+$", location)
	var subscription models.Nef_AsSessQoS_AsSessionWithQoSSubscription
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &subscription))
	require.Equal(t, location, subscription.Self)
	require.Equal(t, "0", subscription.SupportedFeatures)
	request := <-created
	require.NotNil(t, request.AscReqData)
	require.Equal(t, "10.60.0.10", request.AscReqData.UeIpv4)
	require.Equal(t, "internet", request.AscReqData.Dnn)
	require.Equal(t, &models.Snssai{Sst: 1, Sd: "010203"}, request.AscReqData.SliceInfo)
	require.NotNil(t, request.AscReqData.EvSubsc)
	require.Equal(t, request.AscReqData.NotifUri, request.AscReqData.EvSubsc.NotifUri)
	require.Regexp(t, "^http://127[.]0[.]0[.]5:8000/nnef-callback/v1/notification/pcf-qos/[a-f0-9-]+/[a-f0-9-]+$",
		request.AscReqData.NotifUri)
	require.ElementsMatch(t, []models.Pcf_PolAuth_AfEventSubscription{
		{Event: models.Pcf_PolAuth_AfEvent_SUCCESSFUL_RESOURCES_ALLOCATION},
		{Event: models.Pcf_PolAuth_AfEvent_FAILED_RESOURCES_ALLOCATION},
	}, request.AscReqData.EvSubsc.Events)
	component := request.AscReqData.MedComponents["1"]
	require.EqualValues(t, 1, component.MedCompN)
	require.Equal(t, models.Pcf_PolAuth_MediaType_VIDEO, component.MedType)
	require.Equal(t, "video-gbr", component.QosReference)
	require.Equal(t, "1000 Kbps", component.MirBwUl)
	require.Equal(t, "2000 Kbps", component.MirBwDl)
	require.Equal(t, "3000 Kbps", component.MarBwUl)
	require.Equal(t, "4000 Kbps", component.MarBwDl)
	require.Equal(t, []string{
		"permit in 6 from 10.60.0.10 to 192.0.2.10 5201",
		"permit out 6 from 192.0.2.10 5201 to 10.60.0.10",
	}, component.MedSubComps["7"].FDescs)

	path := strings.TrimPrefix(location, "http://127.0.0.5:8000")
	otherAF := strings.Replace(path, "/af-a/", "/af-b/", 1)
	require.Equal(t, http.StatusNotFound, sendQoSRequest(server, http.MethodGet, otherAF, "").Code)
	require.Equal(t, http.StatusNotFound, sendQoSRequest(server, http.MethodDelete, otherAF, "").Code)
	require.Equal(t, http.StatusOK, sendQoSRequest(server, http.MethodGet, path, "").Code)
	require.Equal(t, http.StatusForbidden, sendQoSRequest(server, http.MethodPost, collection, qosSubscriptionBody).Code)
	require.Equal(t, http.StatusInternalServerError, sendQoSRequest(server, http.MethodDelete, path, "").Code)
	require.Equal(t, http.StatusOK, sendQoSRequest(server, http.MethodGet, path, "").Code)
	require.Equal(t, http.StatusNoContent, sendQoSRequest(server, http.MethodDelete, path, "").Code)
	require.Equal(t, http.StatusNotFound, sendQoSRequest(server, http.MethodGet, path, "").Code)
	require.EqualValues(t, 2, deleteCalls.Load())
}

func TestQoSSubscriptionInvalidRequest(t *testing.T) {
	server := newQoSTestServer(t, "", map[string]factory.QoSProfile{
		"video-gbr": {GBRULKbps: 1000, GBRDLKbps: 2000, MBRULKbps: 3000, MBRDLKbps: 4000},
	})
	collection := factory.AsSessionWithQoSResUriPrefix + "/af-a/subscriptions"
	badFlow := strings.Replace(qosSubscriptionBody, "to 192.0.2.10 5201", "to 192.0.2.10 invalid", 1)
	rejected := sendQoSRequest(server, http.MethodPost, collection, badFlow)
	require.Equal(t, http.StatusBadRequest, rejected.Code, rejected.Body.String())
	require.Equal(t, "application/problem+json", rejected.Header().Get("Content-Type"))
	unknownRef := strings.Replace(qosSubscriptionBody, "video-gbr", "unknown", 1)
	require.Equal(t, http.StatusForbidden, sendQoSRequest(server, http.MethodPost, collection, unknownRef).Code)
	disabled := newQoSTestServer(t, "", nil)
	require.Equal(t, http.StatusNotFound, sendQoSRequest(disabled, http.MethodPost, collection, qosSubscriptionBody).Code)
}

func TestQoSSubscriptionRejectedByPCF(t *testing.T) {
	var calls atomic.Int32
	pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, err := fmt.Fprint(w, `{"cause":"REQUESTED_SERVICE_NOT_AUTHORIZED"}`)
		assert.NoError(t, err)
	}))
	server := newQoSTestServer(t, pcf.URL, map[string]factory.QoSProfile{
		"video-gbr": {GBRULKbps: 1000, GBRDLKbps: 2000, MBRULKbps: 3000, MBRDLKbps: 4000},
	})

	collection := factory.AsSessionWithQoSResUriPrefix + "/af-a/subscriptions"
	for range 2 {
		response := sendQoSRequest(server, http.MethodPost, collection, qosSubscriptionBody)
		require.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
		require.Empty(t, response.Header().Get("Location"))
		require.Contains(t, response.Body.String(), "REQUESTED_SERVICE_NOT_AUTHORIZED")
	}
	require.EqualValues(t, 2, calls.Load())
	require.JSONEq(t, "[]", sendQoSRequest(server, http.MethodGet, collection, "").Body.String())
}

func TestQoSAllocationNotification(t *testing.T) {
	const pcfPath = "/npcf-policyauthorization/v1/app-sessions"
	const earlySuccess = `{"evNotifs":[{"event":"SUCCESSFUL_RESOURCES_ALLOCATION","flows":[{"medCompN":1,"fNums":[7]}]}]}`
	const failure = `{"evNotifs":[{"event":"FAILED_RESOURCES_ALLOCATION"}],
		"failedResourcAllocReports":[{"mcResourcStatus":"INACTIVE","flows":[{"medCompN":1,"fNums":[7]}]}]}`
	profiles := map[string]factory.QoSProfile{
		"video-gbr": {GBRULKbps: 1000, GBRDLKbps: 2000, MBRULKbps: 3000, MBRDLKbps: 4000},
	}
	for _, scenario := range []struct {
		name       string
		earlyEvent string
		reject     bool
	}{
		{name: "callback during create", earlyEvent: "callback"},
		{name: "event in PCF create response", earlyEvent: "inline"},
		{name: "create rejected after callback", earlyEvent: "callback", reject: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			delivered := make(chan models.Nef_AsSessQoS_UserPlaneNotificationData, 4)
			var afUnavailable atomic.Bool
			af := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/qos", r.URL.Path)
				assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
				if afUnavailable.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}

				var notification models.Nef_AsSessQoS_UserPlaneNotificationData
				if err := json.NewDecoder(r.Body).Decode(&notification); err != nil {
					t.Errorf("decode AF notification: %v", err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				delivered <- notification
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(af.Close)

			callbackPath := make(chan string, 1)
			nefURL := make(chan string, 1)
			pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == pcfPath+"/pcf-1/delete" {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				assert.Equal(t, pcfPath, r.URL.Path)
				var request models.Pcf_PolAuth_AppSessionContext
				if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&request)) ||
					!assert.NotNil(t, request.AscReqData) || !assert.NotNil(t, request.AscReqData.EvSubsc) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				notifPath := strings.TrimPrefix(request.AscReqData.EvSubsc.NotifUri, "http://127.0.0.5:8000") + "/notify"
				callbackPath <- notifPath
				if scenario.earlyEvent == "callback" {
					body := withPCFEventSubscription(earlySuccess, r.Host, "pcf-1")
					req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, <-nefURL+notifPath, strings.NewReader(body))
					if !assert.NoError(t, err) {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					req.Header.Set("Content-Type", "application/json")
					resp, err := http.DefaultClient.Do(req)
					if assert.NoError(t, err) {
						assert.Equal(t, http.StatusNoContent, resp.StatusCode)
						assert.NoError(t, resp.Body.Close())
					}
					assert.Empty(t, delivered)
				}

				w.Header().Set("Content-Type", "application/json")
				if scenario.reject {
					w.WriteHeader(http.StatusForbidden)
					_, err := fmt.Fprint(w, `{"cause":"REQUESTED_SERVICE_NOT_AUTHORIZED"}`)
					assert.NoError(t, err)
					return
				}
				w.Header().Set("Location", "http://"+r.Host+pcfPath+"/pcf-1")
				w.WriteHeader(http.StatusCreated)
				response := "{}"
				if scenario.earlyEvent == "inline" {
					response = `{"evsNotif":` + earlySuccess + "}"
				}
				_, err := fmt.Fprint(w, response)
				assert.NoError(t, err)
			}))
			server := newQoSTestServer(t, pcf.URL, profiles)
			nef := httptest.NewServer(server.router)
			t.Cleanup(nef.Close)
			nefURL <- nef.URL

			collection := factory.AsSessionWithQoSResUriPrefix + "/af-a/subscriptions"
			request := strings.Replace(qosSubscriptionBody, "http://af.example.test/qos", af.URL+"/qos", 1)
			response := sendQoSRequest(server, http.MethodPost, collection, request)
			var callback string
			select {
			case callback = <-callbackPath:
			default:
				t.Fatal("NEF did not register a callback in PCF")
			}

			postCallback := func(callback, sessionID, event string) *httptest.ResponseRecorder {
				return sendQoSRequest(server, http.MethodPost, callback,
					withPCFEventSubscription(event, strings.TrimPrefix(pcf.URL, "http://"), sessionID))
			}
			if scenario.reject {
				require.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
				require.Empty(t, delivered)
				require.Equal(t, http.StatusNotFound, postCallback(callback, "pcf-1", earlySuccess).Code)
				return
			}
			require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
			location := response.Header().Get("Location")
			requireQoSEvent(t, delivered, location, models.Nef_AsSessQoS_UserPlaneEvent_SUCCESSFUL_RESOURCES_ALLOCATION)

			unrelated := strings.Replace(failure, `"fNums":[7]`, `"fNums":[8]`, 1)
			require.Equal(t, http.StatusNoContent, postCallback(callback, "pcf-1", unrelated).Code)
			require.Equal(t, http.StatusNotFound, postCallback(callback, "pcf-other", failure).Code)
			wrongToken := path.Join(path.Dir(path.Dir(callback)), "wrong-token", "notify")
			require.Equal(t, http.StatusNotFound, postCallback(wrongToken, "pcf-1", failure).Code)
			require.Empty(t, delivered)

			afUnavailable.Store(true)
			require.Equal(t, http.StatusNoContent, postCallback(callback, "pcf-1", failure).Code)
			afUnavailable.Store(false)
			requireQoSEvent(t, delivered, location, models.Nef_AsSessQoS_UserPlaneEvent_FAILED_RESOURCES_ALLOCATION)

			subscriptionPath := strings.TrimPrefix(location, "http://127.0.0.5:8000")
			require.Equal(t, http.StatusNoContent, sendQoSRequest(server, http.MethodDelete, subscriptionPath, "").Code)
			require.Equal(t, http.StatusNotFound, postCallback(callback, "pcf-1", earlySuccess).Code)
			require.Empty(t, delivered)
		})
	}
}

func withPCFEventSubscription(event, host, sessionID string) string {
	return fmt.Sprintf(`{"evSubsUri":"http://%s/npcf-policyauthorization/v1/app-sessions/%s/events-subscription",%s`,
		host, sessionID, strings.TrimPrefix(event, "{"))
}

func requireQoSEvent(
	t *testing.T,
	delivered <-chan models.Nef_AsSessQoS_UserPlaneNotificationData,
	location string,
	event models.Nef_AsSessQoS_UserPlaneEvent,
) {
	t.Helper()
	select {
	case notification := <-delivered:
		require.Equal(t, location, notification.Transaction)
		require.Equal(t, []models.Nef_AsSessQoS_UserPlaneEventReport{{Event: event, FlowIds: []int32{7}}},
			notification.EventReports)
	case <-time.After(4 * time.Second):
		t.Fatalf("AF did not receive %s", event)
	}
}

func qosLifecycleProfiles() map[string]factory.QoSProfile {
	return map[string]factory.QoSProfile{
		"video-gbr": {GBRULKbps: 1000, GBRDLKbps: 2000, MBRULKbps: 3000, MBRDLKbps: 4000},
		"premium":   {GBRULKbps: 1500, GBRDLKbps: 2500, MBRULKbps: 3500, MBRDLKbps: 4500},
	}
}

func createLifecycleSubscription(t *testing.T, server *Server, body string) string {
	t.Helper()
	response := sendQoSRequest(server, http.MethodPost, factory.AsSessionWithQoSResUriPrefix+"/af-a/subscriptions", body)
	require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
	return strings.TrimPrefix(response.Header().Get("Location"), "http://127.0.0.5:8000")
}

func TestQoSTerminationLifecycle(t *testing.T) {
	var unavailable atomic.Bool
	delivered := make(chan models.Nef_AsSessQoS_UserPlaneNotificationData, 4)
	af := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() {
			w.WriteHeader(503)
			return
		}
		var event models.Nef_AsSessQoS_UserPlaneNotificationData
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&event)) {
			w.WriteHeader(400)
			return
		}
		delivered <- event
		w.WriteHeader(204)
	}))
	t.Cleanup(af.Close)
	callbacks := make(chan string, 1)
	returned := make(chan struct{})
	var deletes atomic.Int32
	pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/delete") {
			select {
			case <-returned:
			case <-time.After(time.Second):
				t.Error("PCF cleanup started before termination callback returned")
			}
			deletes.Add(1)
			w.WriteHeader(204)
			return
		}
		var request models.Pcf_PolAuth_AppSessionContext
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&request)) {
			w.WriteHeader(400)
			return
		}
		callbacks <- strings.TrimPrefix(request.AscReqData.NotifUri, "http://127.0.0.5:8000")
		w.Header().Set("Location", "http://"+r.Host+"/npcf-policyauthorization/v1/app-sessions/pcf-1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		_, err := w.Write([]byte(`{}`))
		assert.NoError(t, err)
	}))
	server := newQoSTestServer(t, pcf.URL, qosLifecycleProfiles())
	requestBody := strings.Replace(qosSubscriptionBody, "http://af.example.test/qos", af.URL, 1)
	subscription := createLifecycleSubscription(t, server, requestBody)
	callback := <-callbacks
	unavailable.Store(true)
	failed := `{"evNotifs":[{"event":"FAILED_RESOURCES_ALLOCATION"}]}`
	eventBody := withPCFEventSubscription(failed, strings.TrimPrefix(pcf.URL, "http://"), "pcf-1")
	require.Equal(t, 204, sendQoSRequest(server, http.MethodPost, callback+"/notify", eventBody).Code)
	body := `{"termCause":"ALL_SDF_DEACTIVATION","resUri":"/app-sessions/pcf-1"}`
	require.Equal(t, 400, sendQoSRequest(server, http.MethodPost, callback+"/terminate", `{}`).Code)
	wrongToken := strings.Replace(callback, path.Base(callback), "wrong-token", 1) + "/terminate"
	require.Equal(t, 404, sendQoSRequest(server, http.MethodPost, wrongToken, body).Code)
	require.Equal(t, 204, sendQoSRequest(server, http.MethodPost, callback+"/terminate", body).Code)
	close(returned)
	require.Equal(t, 404, sendQoSRequest(server, http.MethodGet, subscription, "").Code)
	require.Equal(t, 204, sendQoSRequest(server, http.MethodPost, callback+"/terminate", body).Code)
	require.Eventually(t, func() bool { return deletes.Load() == 1 }, 3*time.Second, 10*time.Millisecond)
	require.Empty(t, delivered, "PCF cleanup must not wait for AF availability")
	unavailable.Store(false)
	requireQoSEvent(t, delivered, "http://127.0.0.5:8000"+subscription,
		models.Nef_AsSessQoS_UserPlaneEvent_FAILED_RESOURCES_ALLOCATION)
	requireQoSEvent(t, delivered, "http://127.0.0.5:8000"+subscription,
		models.Nef_AsSessQoS_UserPlaneEvent_SESSION_TERMINATION)
	require.EqualValues(t, 1, deletes.Load())
	require.Equal(t, 204, sendQoSRequest(server, http.MethodDelete, subscription, "").Code)
	require.Empty(t, delivered)
}

func sendQoSMergePatch(server *Server, subscription, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequestWithContext(context.Background(), http.MethodPatch,
		subscription, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/merge-patch+json")
	response := httptest.NewRecorder()
	server.router.ServeHTTP(response, request)
	return response
}

func TestQoSSubscriptionUpdate(t *testing.T) {
	delivered := make(chan models.Nef_AsSessQoS_UserPlaneNotificationData, 4)
	af := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event models.Nef_AsSessQoS_UserPlaneNotificationData
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&event)) {
			w.WriteHeader(400)
			return
		}
		delivered <- event
		w.WriteHeader(204)
	}))
	t.Cleanup(af.Close)
	changes := make(chan models.Pcf_PolAuth_AppSessionContextUpdateDataPatch, 4)
	callbacks := make(chan string, 1)
	var nefURL string
	var reject atomic.Bool
	var calls atomic.Int32
	var callback string
	pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPatch {
			calls.Add(1)
			if reject.Load() {
				w.WriteHeader(403)
				_, err := w.Write([]byte(`{"status":403,"cause":"REQUESTED_SERVICE_NOT_AUTHORIZED"}`))
				assert.NoError(t, err)
				return
			}
			var update models.Pcf_PolAuth_AppSessionContextUpdateDataPatch
			if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&update)) {
				w.WriteHeader(400)
				return
			}
			changes <- update
			event := `{"evNotifs":[{"event":"SUCCESSFUL_RESOURCES_ALLOCATION","flows":[{"medCompN":1,"fNums":[8]}]}]}`
			eventBody := withPCFEventSubscription(event, r.Host, "pcf-1")
			request, err := http.NewRequestWithContext(r.Context(), http.MethodPost,
				nefURL+callback+"/notify", strings.NewReader(eventBody))
			if !assert.NoError(t, err) {
				w.WriteHeader(500)
				return
			}
			request.Header.Set("Content-Type", "application/json")
			response, err := http.DefaultClient.Do(request)
			if assert.NoError(t, err) {
				assert.Equal(t, 204, response.StatusCode)
				assert.NoError(t, response.Body.Close())
			}
			assert.Empty(t, delivered, "early callback must wait for the committed update")
			_, err = w.Write([]byte(`{}`))
			assert.NoError(t, err)
			return
		}
		var request models.Pcf_PolAuth_AppSessionContext
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&request)) {
			w.WriteHeader(400)
			return
		}
		callbacks <- strings.TrimPrefix(request.AscReqData.NotifUri, "http://127.0.0.5:8000")
		w.Header().Set("Location", "http://"+r.Host+"/npcf-policyauthorization/v1/app-sessions/pcf-1")
		w.WriteHeader(201)
		_, err := w.Write([]byte(`{}`))
		assert.NoError(t, err)
	}))
	server := newQoSTestServer(t, pcf.URL, qosLifecycleProfiles())
	nef := httptest.NewServer(server.router)
	t.Cleanup(nef.Close)
	nefURL = nef.URL
	original := strings.Replace(qosSubscriptionBody, "http://af.example.test/qos", af.URL, 1)
	subscription := createLifecycleSubscription(t, server, original)
	callback = <-callbacks
	updated := strings.Replace(strings.Replace(original, `"video-gbr"`, `"premium"`, 1), `"flowId": 7`, `"flowId": 8`, 1)
	response := sendQoSRequest(server, http.MethodPut, subscription, updated)
	require.Equal(t, 200, response.Code, response.Body.String())
	update := <-changes
	require.NotNil(t, update.AscReqData.EvSubsc)
	require.Len(t, update.AscReqData.EvSubsc.Events, 2)
	require.Equal(t, "http://127.0.0.5:8000"+callback, update.AscReqData.EvSubsc.NotifUri)
	component := update.AscReqData.MedComponents["1"]
	require.Equal(t, "premium", component.QosReference)
	require.Equal(t, "3500 Kbps", component.MarBwUl)
	require.Nil(t, component.MedSubComps["7"])
	require.NotNil(t, component.MedSubComps["8"])
	select {
	case event := <-delivered:
		require.Equal(t, []int32{8}, event.EventReports[0].FlowIds)
	case <-time.After(4 * time.Second):
		t.Fatal("updated-flow callback was not delivered")
	}
	response = sendQoSMergePatch(server, subscription, `{"qosReference":"video-gbr"}`)
	require.Equal(t, 200, response.Code, response.Body.String())
	require.Equal(t, "3000 Kbps", (<-changes).AscReqData.MedComponents["1"].MarBwUl)
	select {
	case <-delivered:
	case <-time.After(4 * time.Second):
		t.Fatal("patch callback was not delivered")
	}
	before := calls.Load()
	require.Equal(t, 400, sendQoSMergePatch(server, subscription, `{"qosReference":null}`).Code)
	require.Equal(t, 400, sendQoSMergePatch(server, subscription, `{"ueIpv4Addr":"10.60.0.20"}`).Code)
	require.Equal(t, 415, sendQoSRequest(server, http.MethodPatch, subscription, `{}`).Code)
	otherUE := strings.Replace(updated, "10.60.0.10", "10.60.0.20", 1)
	require.Equal(t, 400, sendQoSRequest(server, http.MethodPut, subscription, otherUE).Code)
	require.Equal(t, before, calls.Load())
	reject.Store(true)
	require.Equal(t, 403, sendQoSMergePatch(server, subscription, `{"qosReference":"premium"}`).Code)
	fetched := sendQoSRequest(server, http.MethodGet, subscription, "")
	require.Equal(t, 200, fetched.Code)
	require.Contains(t, fetched.Body.String(), `"qosReference":"video-gbr"`)
}

func TestQoSStateRecoveryAndRetries(t *testing.T) {
	var unavailable atomic.Bool
	unavailable.Store(true)
	delivered := make(chan models.Nef_AsSessQoS_UserPlaneNotificationData, 4)
	af := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if unavailable.Load() {
			w.WriteHeader(503)
			return
		}
		var event models.Nef_AsSessQoS_UserPlaneNotificationData
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&event)) {
			w.WriteHeader(400)
			return
		}
		delivered <- event
		w.WriteHeader(204)
	}))
	t.Cleanup(af.Close)
	callbacks := make(chan string, 1)
	pcf := newQoSPCFServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request models.Pcf_PolAuth_AppSessionContext
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&request)) {
			w.WriteHeader(400)
			return
		}
		callbacks <- strings.TrimPrefix(request.AscReqData.NotifUri, "http://127.0.0.5:8000")
		w.Header().Set("Location", "http://"+r.Host+"/npcf-policyauthorization/v1/app-sessions/pcf-1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(201)
		_, err := w.Write([]byte(`{}`))
		assert.NoError(t, err)
	}))
	state := filepath.Join(t.TempDir(), "qos.json")
	first, stop := newQoSTestServerWithState(t, pcf.URL, qosLifecycleProfiles(), state)
	requestBody := strings.Replace(qosSubscriptionBody, "http://af.example.test/qos", af.URL, 1)
	subscription := createLifecycleSubscription(t, first, requestBody)
	callback := <-callbacks
	event := `{"evNotifs":[{"event":"FAILED_RESOURCES_ALLOCATION"}]}`
	eventBody := withPCFEventSubscription(event, strings.TrimPrefix(pcf.URL, "http://"), "pcf-1")
	require.Equal(t, 204, sendQoSRequest(first, http.MethodPost, callback+"/notify", eventBody).Code)
	stop()
	info, err := os.Stat(state)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	data, err := os.ReadFile(state)
	require.NoError(t, err)
	var saved struct {
		Deliveries map[string]json.RawMessage `json:"deliveries"`
	}
	require.NoError(t, json.Unmarshal(data, &saved))
	require.Len(t, saved.Deliveries, 1)
	unavailable.Store(false)
	second, _ := newQoSTestServerWithState(t, pcf.URL, qosLifecycleProfiles(), state)
	require.Equal(t, 200, sendQoSRequest(second, http.MethodGet, subscription, "").Code)
	requireQoSEvent(t, delivered, "http://127.0.0.5:8000"+subscription,
		models.Nef_AsSessQoS_UserPlaneEvent_FAILED_RESOURCES_ALLOCATION)
	require.Eventually(t, func() bool {
		data, readErr := os.ReadFile(state)
		if readErr != nil {
			return false
		}
		var persisted struct {
			Deliveries map[string]json.RawMessage `json:"deliveries"`
		}
		return json.Unmarshal(data, &persisted) == nil && len(persisted.Deliveries) == 0
	}, time.Second, 10*time.Millisecond)
	// A notification must not be acknowledged or sent when its durable enqueue fails.
	require.NoError(t, os.Remove(state))
	require.NoError(t, os.Mkdir(state, 0o700))
	require.Equal(t, 503, sendQoSRequest(second, http.MethodPost, callback+"/notify", eventBody).Code)
	require.Empty(t, delivered)
}

func TestQoSRejectsCorruptPersistentState(t *testing.T) {
	file := filepath.Join(t.TempDir(), "qos.json")
	for _, contents := range []string{"{", `{"version":2}`, `{"version":1} {}`} {
		require.NoError(t, os.WriteFile(file, []byte(contents), 0o600))
		app := &qosTestNEF{cfg: &factory.Config{Configuration: &factory.Configuration{
			Sbi: &factory.Sbi{}, QoSStateFile: file,
		}}}
		proc, err := processor.NewProcessor(app)
		require.Error(t, err)
		require.Nil(t, proc)
	}
}
