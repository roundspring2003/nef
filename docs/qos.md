# AF Session with QoS

This branch exposes the IPv4 lab path:

`AF / NEF gateway → NEF → PCF PolicyAuthorization → SMF → UPF`

Enable `3gpp-as-session-with-qos` and `nnef-callback` in `serviceList`, and
configure `qosProfiles` in `config/nefcfg.yaml`. Profile names such as
`video-gbr` are operator-defined `qosReference` values. They select the GBR/MBR
values sent to PCF; the AF cannot supply arbitrary bitrates.

## API example

The UE must already have an active PDU session. Replace addresses and the
callback destination with those reachable in your deployment. If the NRF
advertises OAuth as required, include a valid bearer token with the
`3gpp-as-session-with-qos` scope on the AF-facing requests below.

```sh
curl -i -X POST \
  http://127.0.0.5:8000/3gpp-as-session-with-qos/v1/af-lab/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{
    "ueIpv4Addr": "10.60.0.1",
    "dnn": "internet",
    "snssai": {"sst": 1, "sd": "010203"},
    "notificationDestination": "http://10.100.200.50:8091/qos",
    "qosReference": "video-gbr",
    "flowInfo": [{
      "flowId": 7,
      "flowDescriptions": [
        "permit in 17 from 10.60.0.1 to 10.100.200.50 5201",
        "permit out 17 from 10.100.200.50 5201 to 10.60.0.1"
      ]
    }]
  }'
```

Save the response's `Location` as `subscription_uri`. A `201` response means
that PCF accepted the application session. Wait for the AF callback's
`SUCCESSFUL_RESOURCES_ALLOCATION` before treating resource allocation as
confirmed. `FAILED_RESOURCES_ALLOCATION` reports failure. Neither the HTTP
response nor an allocation notification measures throughput.

```sh
curl "$subscription_uri"
curl -i -X PATCH "$subscription_uri" \
  -H 'Content-Type: application/merge-patch+json' \
  -d '{"qosReference":"video-premium"}'
curl -i -X DELETE "$subscription_uri"
```

`PUT` replaces the subscription using the same body type as creation.
`PATCH` accepts the supported fields of the generated NEF patch model.
Updates cannot change the UE address, IP domain, DNN or S-NSSAI; create a new
subscription to target another PDU session. Conflicting updates return `409`.
PCF rejection leaves the previous NEF subscription unchanged.

## Notifications and restart recovery

NEF supplies PCF a subscription-specific callback URI with an unguessable
token. The `/notify` endpoint accepts allocation events, and `/terminate`
accepts PCF `TerminationInfo`. Notification callback routes use this URI token;
the service's AF-facing operations use the existing OAuth middleware.

A PCF termination hides the subscription from GET/list and queues
`SESSION_TERMINATION` for the AF. NEF acknowledges PCF before asynchronously
requesting application-session deletion. Repeated termination callbacks and AF
DELETE requests are idempotent during the 24-hour retention of closed records.

Set `configuration.qosStateFile` to persist committed subscriptions and the
notification outbox together. Mount its directory as a persistent volume.
The state file has mode `0600` and a 16 MiB size limit; use one NEF process per file. An empty path
uses memory only. A corrupt or unsupported state file prevents startup.

NEF acknowledges accepted callbacks after saving their queue entry. It retries
failed AF delivery with exponential backoff from 1 to 64 seconds, preserving
order for each subscription. The queue holds at most 1024 deliveries; queue or
storage failures return `503` to PCF. PCF session cleanup proceeds independently
of a blocked earlier AF delivery. Delivery is at least once: a crash between AF
acceptance and the saved acknowledgement can repeat a notification, so AFs must
tolerate duplicates. A slow destination shares the current worker with other
destinations. Persistence recovers committed records; it does not implement a
distributed transaction or reconciliation for a crash during an N5 operation,
or restore PCF/SMF state if those NFs lose their sessions.

## Downstream requirements and current limits

The PCF must decode N5 PATCH as `AppSessionContextUpdateDataPatch.ascReqData`
([TS 29.514, tables 5.3.3.3.2-1 and 5.6.2.43-1](https://www.etsi.org/deliver/etsi_ts/129500_129599/129514/17.11.00_60/ts_129514v171100p.pdf)).
A PCF that decodes the body directly as `AppSessionContextUpdateData` can return
`200` while ignoring the requested media update. Use the PCF N5 PATCH parsing
fix alongside the resource-allocation reporting changes in PCF #111 and SMF
#295. A mock PCF test alone cannot establish that an update reached UPF.

The current NEF supports one IPv4 flow with an uplink and a downlink filter.
IPv6/Ethernet, multiple flow entries, alternative QoS negotiation, usage
thresholds and QoS monitoring are not implemented. Unsupported optional
requests are rejected rather than advertised as active features.

The gateway's intent-to-NEF adapter and actual UE/gNB handling are separate
integration components. The local ci-test harness can exercise NGAP resource
acceptance/rejection; the current free-ran-ue dispatcher lacks the
network-initiated PDU Session Resource Modify Request and UE PDU Session
Modification Command handlers needed to replace that harness. UPF traffic
shaping must be verified separately with FlowQoS enabled and measured traffic.

The OAuth-enabled integration additionally requires a compatible NRF build and
certificates. The cached lab NRF image generates a certificate without an
`urn:uuid` URI SAN, so current NEF/PCF/SMF reject it during startup. Keep the
trusted issuer/audience validation enabled and update NRF and its certificates
before attempting an OAuth-enabled full-core run. OAuth middleware and callback
route behavior are covered by the regression tests; the cached-image full-core
OAuth run has not passed.

Run regression checks with `go test -race ./...` and `golangci-lint run`.
Lifecycle, retry, restart and validation cases are in the existing
`internal/sbi/api_qos_test.go`; OAuth route checks are in
`internal/sbi/oauth_callback_test.go`.
