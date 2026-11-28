package sbi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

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
	n := &qosTestNEF{cfg: &factory.Config{
		Configuration: &factory.Configuration{
			Sbi:         &factory.Sbi{Scheme: "http", RegisterIPv4: "127.0.0.5", BindingIPv4: "127.0.0.5", Port: 8000},
			ServiceList: []factory.Service{{ServiceName: factory.ServiceAsSessionWithQoS}},
			QoSProfiles: profiles,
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
	return server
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
	require.Equal(t, location, request.AscReqData.NotifUri)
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
