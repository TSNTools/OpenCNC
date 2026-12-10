package internalOptimizer

import (
	"encoding/json"
	"os"
	"testing"

	streamconfig "OpenCNC/common/structures/stream_config"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"

	"OpenCNC/common/structures/qbv"

	"OpenCNC/common/structures/topology"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// These tests exercise shared structural validation with a preserved OpenCNC
// snapshot, followed by native application of valid synthetic results. They do
// not exercise live Manager semantics, optimizer computation or deployment.
func boundaryRequestAndOriginal(t *testing.T) ([]byte, *forwardingplane.ForwardingPlaneModel, []map[string]any) {
	t.Helper()
	// Reuse the existing CNC fixture converter rather than inventing another
	// topology/protobuf representation. It has ES1 -> SW1 -> SW2 -> ES2.
	_, original := originalRequestAndSnapshotForResponseTest(t)
	if len(original.GetStreams()) != 2 ||
		original.GetStreams()[0].GetConfiguration() == nil ||
		len(original.GetStreams()[0].GetConfiguration().GetPath()) != 2 {
		t.Fatal("expected existing two-stream, two-hop CNC fixture")
	}

	// Capture the same route in response format, then clear it only from the
	// first stream. The second stream remains fixed and must be preserved.
	path := make([]map[string]any, 0, len(original.Streams[0].Configuration.Path))
	for _, hop := range original.Streams[0].Configuration.Path {
		path = append(path, map[string]any{
			"hopNumber":     hop.GetHopNumber(),
			"bridgeId":      hop.GetBridgeId(),
			"ingressPortId": hop.GetIngressPortId(),
			"egressPortId":  hop.GetEgressPortId(),
		})
	}
	original.Streams[0].Configuration.Path = nil

	fixture, err := os.ReadFile("testdata/realistic_cnc_request.json")
	if err != nil {
		t.Fatal(err)
	}
	var cncInput struct {
		OptimizationTask json.RawMessage `json:"optimizationTask"`
	}
	if err := json.Unmarshal(fixture, &cncInput); err != nil {
		t.Fatal(err)
	}
	var task optimizationcontract.OptimizationTask
	if err := protojson.Unmarshal(cncInput.OptimizationTask, &task); err != nil {
		t.Fatal(err)
	}
	firstID := original.GetStreams()[0].GetDefinition().GetStreamId()
	key := requestadapter.StreamKey(firstID.GetMacAddress(), firstID.GetUniqueId())
	requestFPM, err := fillMissingPCPToQueueMappings(original)
	if err != nil {
		t.Fatal(err)
	}

	request, err := requestadapter.BuildOptimizerRequest(
		&task, requestFPM, requestadapter.SchemaJSON(),
		requestadapter.RequestOptions{
			CNCQueuePriorityOrder: true,
			Mechanisms:            []requestadapter.MechanismSelection{{Name: "CBS"}},
			Streams: map[string]requestadapter.StreamOptions{
				key: {Routing: "optimize", Scheduling: "optimize", Placement: "fixed"},
			},
		},
	)
	if err != nil {
		t.Fatalf("build actual v1.4 request for pathless stream: %v", err)
	}
	return request, original, path
}

func boundaryResponse(t *testing.T, original *forwardingplane.ForwardingPlaneModel, path []map[string]any, withCBS bool) []byte {
	t.Helper()
	identity := original.GetStreams()[0].GetDefinition().GetStreamId()
	changes := map[string]any{
		"streams": []any{map[string]any{
			"streamId": map[string]any{
				"macAddress": identity.GetMacAddress(),
				"uniqueId":   identity.GetUniqueId(),
			},
			"configuration": map[string]any{"path": path},
		}},
	}
	if withCBS {
		changes["configuration"] = map[string]any{
			"nodeConfigs": []any{map[string]any{
				"nodeId": "SW1",
				"portConfigs": []any{map[string]any{
					"portId": "s1-out",
					"queueConfigs": []any{map[string]any{
						"queueId":    3,
						"scheduling": "CREDIT_BASED_SHAPER",
						"cbs": []any{map[string]any{
							"egressQueueId":     3,
							"adminState":        "ENABLED",
							"adminIdleSlopeBps": 12000000,
							"sendSlopeBps":      88000000,
							"hiCreditBytes":     26,
							"loCreditBytes":     175,
						}},
					}},
				}},
			}},
		}
	}
	result := map[string]any{
		"schemaVersion":    "1.3",
		"optimizer":        map[string]any{"id": "CBS", "name": "CBS", "version": "unversioned"},
		"optimizedAgainst": nil,
		"status":           "success",
		"solution": map[string]any{
			"type": "configuration", "representation": "partial", "changes": changes,
		},
		"outcome": map[string]any{
			"feasibility": "feasible", "optimality": "notProven", "configurationChanged": true,
		},
		"kpis": map[string]any{}, "warnings": []any{}, "errors": []any{},
	}
	payload, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestBoundaryRealSharedValidationThenNativeGeneratedRoute(t *testing.T) {
	useFakeSnapshotStore(t)
	request, original, path := boundaryRequestAndOriginal(t)
	before := proto.Clone(original)
	const jobID = "job-boundary-route-only"
	saveResponseContextForTest(t, jobID, request, original)

	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload(boundaryResponse(t, original, path, false), validationContext)
	if err != nil {
		t.Fatalf("structural validation rejected generated route: %v", err)
	}
	updated, err := applyResponseForTest(validated)
	if err != nil {
		t.Fatalf("native path projection after shared validation: %v", err)
	}
	if updated == nil || updated == original {
		t.Fatal("native result should be an independent updated model")
	}
	expected := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	// Restore the stream identity and insert the two-hop route; preserve all other fields.
	expected.Streams[0].Configuration.StreamId = expected.Streams[0].Definition.StreamId
	for _, v := range path {
		expected.Streams[0].Configuration.Path = append(expected.Streams[0].Configuration.Path,
			&streamconfig.StreamHop{
				HopNumber: v["hopNumber"].(uint32), BridgeId: v["bridgeId"].(string),
				IngressPortId: v["ingressPortId"].(string), EgressPortId: v["egressPortId"].(string),
			})
	}
	if !proto.Equal(updated, expected) {
		t.Fatal("native result differs from the expected stream identity and generated path")
	}
	if !proto.Equal(original, before) {
		t.Fatal("validation or application mutated the preserved original FPM")
	}
}

func TestBoundaryRealSharedValidationThenCombinedCBSAndRoute(t *testing.T) {
	useFakeSnapshotStore(t)
	request, original, path := boundaryRequestAndOriginal(t)
	before := proto.Clone(original)
	const jobID = "job-boundary-cbs-route"
	saveResponseContextForTest(t, jobID, request, original)
	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload(boundaryResponse(t, original, path, true), validationContext)
	if err != nil {
		t.Fatalf("actual shared validation rejected combined response: %v", err)
	}
	updated, err := applyResponseForTest(validated)
	if err != nil {
		t.Fatalf("native CBS+route application: %v", err)
	}
	if len(updated.GetStreams()[0].GetConfiguration().GetPath()) != len(path) {
		t.Fatal("combined response lost the generated path")
	}
	if findQueueInTest(t, updated, "SW1", "s1-out", 3).GetCbs()[0].GetAdminIdleSlopeBps() != 12000000 {
		t.Fatal("combined response lost CBS queue values")
	}
	if !proto.Equal(updated.GetStreams()[1], original.GetStreams()[1]) || !proto.Equal(original, before) {
		t.Fatal("unrelated stream or original model modified")
	}
}

func TestBoundaryStructuralValidationLeavesRouteSemanticsToManager(t *testing.T) {
	useFakeSnapshotStore(t)
	request, original, path := boundaryRequestAndOriginal(t)
	before := proto.Clone(original)
	const jobID = "job-boundary-invalid-route"
	saveResponseContextForTest(t, jobID, request, original)
	path[0]["ingressPortId"] = "nonexistent-port"
	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload(boundaryResponse(t, original, path, false), validationContext)
	if err != nil || validated == nil {
		t.Fatalf("schema-valid route must not trigger Manager semantic validation in CNC: %v", err)
	}
	// This deliberately invalid route must be rejected by Manager semantics.
	// Do not apply it: the structural test does not simulate Manager acceptance.
	if !proto.Equal(original, before) {
		t.Fatal("rejected response changed original model")
	}
}

func TestBoundaryStructuralValidationLeavesRequiredRouteCheckToManager(t *testing.T) {
	useFakeSnapshotStore(t)
	request, original, _ := boundaryRequestAndOriginal(t)
	const jobID = "job-boundary-missing-route"
	saveResponseContextForTest(t, jobID, request, original)
	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload([]byte(successfulNoChangeCBSResponse), validationContext)
	if err != nil || validated == nil {
		t.Fatalf("schema-valid no-op must not repeat the Manager's required-route check: %v", err)
	}
	// Required routes are a Manager obligation; this synthetic result is not applied.
}

func TestBoundaryRealSharedValidationThenTASApplication(t *testing.T) {
	useFakeSnapshotStore(t)

	_, original := originalRequestAndSnapshotForResponseTest(t)

	t.Setenv("OAAS_MECHANISM", "TAS")

	// Declare TAS support for the synthetic test topology.
	for _, node := range original.GetTopology().GetNodes() {
		for _, port := range node.GetPorts() {
			if caps := port.GetCapabilities(); caps != nil {
				caps.SupportsTas = true
				caps.SupportsTimeSync = true
			}
		}
	}

	// Reuse the existing CNC task fixture.
	data, err := os.ReadFile("testdata/realistic_cnc_request.json")
	if err != nil {
		t.Fatal(err)
	}

	var fixture struct {
		OptimizationTask json.RawMessage `json:"optimizationTask"`
	}

	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}

	var task optimizationcontract.OptimizationTask
	if err := protojson.Unmarshal(fixture.OptimizationTask, &task); err != nil {
		t.Fatal(err)
	}

	before := proto.Clone(original)

	request, err := buildOaaSRequest(&task, original, nil, false)
	if err != nil {
		t.Fatalf("build TAS request: %v", err)
	}

	const jobID = "job-boundary-tas"
	saveResponseContextForTest(t, jobID, request, original)

	payload := `{
        "schemaVersion": "1.3",
        "optimizer": {
            "id": "test-tas",
            "name": "TAS",
            "version": "test"
        },
        "optimizedAgainst": null,
        "status": "success",
        "solution": {
            "type": "configuration",
            "representation": "partial",
            "changes": {
                "configuration": {
                    "nodeConfigs": [{
                        "nodeId": "SW1",
                        "portConfigs": [{
                            "portId": "s1-out",
                            "gcl": {
                                "scheduleId": "tas-test",
                                "cycleTime": 1000000,
                                "adminState": "ENABLED",
                                "entries": [
                                    {
                                        "index": 0,
                                        "startTimeNs": 0,
                                        "timeInterval": 10000,
                                        "gateStates": "CA=="
                                    },
                                    {
                                        "index": 1,
                                        "startTimeNs": 10000,
                                        "timeInterval": 990000,
                                        "gateStates": "AQ=="
                                    }
                                ]
                            }
                        }]
                    }]
                },
                "streams": [{
                    "streamId": {
                        "macAddress": "02:00:00:00:00:01",
                        "uniqueId": 1
                    },
                    "configuration": {
                        "timeAwareOffsetNs": 0
                    }
                }]
            }
        },
        "outcome": {
            "feasibility": "feasible",
            "optimality": "notProven",
            "configurationChanged": true
        },
        "kpis": {},
        "warnings": [],
        "errors": []
    }`

	// Actual shared contract validation.
	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload([]byte(payload), validationContext)
	if err != nil {
		t.Fatalf("shared TAS validation failed: %v", err)
	}

	// Native response application.
	updated, err := applyResponseForTest(validated)
	if err != nil {
		t.Fatalf("native TAS application failed: %v", err)
	}

	expected := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)

	expected.Streams[0].Configuration.StreamId = expected.Streams[0].Definition.StreamId
	expected.Streams[0].Configuration.TimeAwareOffsetNs = proto.Uint64(0)

	for _, node := range expected.Configuration.NodeConfigs {
		if node.GetNodeId() != "SW1" {
			continue
		}

		for _, port := range node.PortConfigs {
			if port.GetPortId() == "s1-out" {
				port.Gcl = &qbv.GateControlList{
					ScheduleId: "tas-test",
					CycleTime:  1000000,
					AdminState: qbv.AdminState_ENABLED,
					Entries: []*qbv.GateControlEntry{
						{
							Index:        0,
							TimeInterval: 10000,
							GateStates:   []byte{8},
						},
						{
							Index:        1,
							TimeInterval: 990000,
							GateStates:   []byte{1},
						},
					},
				}
			}
		}
	}

	if !proto.Equal(updated, expected) {
		t.Fatal("incorrect TAS mapping or unrelated fields modified")
	}

	if !proto.Equal(original, before) ||
		!proto.Equal(validated.OriginalFPM, before) {
		t.Fatal("preserved original model was modified")
	}
}

func TestBoundaryRouteReplacementLeavesAuthorizationToManager(t *testing.T) {
	useFakeSnapshotStore(t)
	_, original := originalRequestAndSnapshotForResponseTest(t)

	// Create a valid alternative link between SW1 and SW2.
	sw1 := original.Topology.Nodes[1]
	sw2 := original.Topology.Nodes[2]

	out := proto.Clone(sw1.Ports[1]).(*topology.Port)
	out.Id = "s1-alt"
	sw1.Ports = append(sw1.Ports, out)

	in := proto.Clone(sw2.Ports[0]).(*topology.Port)
	in.Id = "s2-alt"
	sw2.Ports = append(sw2.Ports, in)

	link := proto.Clone(original.Topology.Links[1]).(*topology.Link)
	link.Id = "L2-alt"
	link.SourcePort = "s1-alt"
	link.DestinationPort = "s2-alt"
	original.Topology.Links = append(original.Topology.Links, link)

	// Isolate routing from existing queue assignments.
	original.Streams[0].Configuration.QueueAssignments = nil

	path := []map[string]any{
		{
			"hopNumber":     0,
			"bridgeId":      "SW1",
			"ingressPortId": "s1-in",
			"egressPortId":  "s1-alt",
		},
		{
			"hopNumber":     1,
			"bridgeId":      "SW2",
			"ingressPortId": "s2-alt",
			"egressPortId":  "s2-out",
		},
	}

	data, err := os.ReadFile("testdata/realistic_cnc_request.json")
	if err != nil {
		t.Fatal(err)
	}

	var fixture struct {
		OptimizationTask json.RawMessage `json:"optimizationTask"`
	}

	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}

	var task optimizationcontract.OptimizationTask
	if err := protojson.Unmarshal(fixture.OptimizationTask, &task); err != nil {
		t.Fatal(err)
	}

	before := proto.Clone(original)

	for _, routing := range []string{"fixed", "optimize"} {
		t.Run(routing, func(t *testing.T) {
			controls := make(map[string]requestadapter.StreamOptions)

			for i, item := range original.Streams {
				id := item.Definition.GetStreamId()
				key := requestadapter.StreamKey(
					id.GetMacAddress(), id.GetUniqueId(),
				)

				decision := "fixed"
				if i == 0 {
					decision = routing
				}

				controls[key] = requestadapter.StreamOptions{
					Routing:    decision,
					Scheduling: "optimize",
					Placement:  "fixed",
				}
			}

			requestFPM, err := fillMissingPCPToQueueMappings(original)
			if err != nil {
				t.Fatal(err)
			}

			request, err := requestadapter.BuildOptimizerRequest(
				&task,
				requestFPM,
				requestadapter.SchemaJSON(),
				requestadapter.RequestOptions{
					CNCQueuePriorityOrder: true,
					Mechanisms: []requestadapter.MechanismSelection{
						{Name: "CBS"},
					},
					Streams: controls,
				},
			)
			if err != nil {
				t.Fatal(err)
			}

			jobID := "job-route-replacement-" + routing
			saveResponseContextForTest(t, jobID, request, original)

			validationContext, err := loadPreservedJobData(jobID)
			if err != nil {
				t.Fatalf("load response validation context: %v", err)
			}
			validated, err := validateOptimizerPayload(boundaryResponse(t, original, path, false), validationContext)

			if err != nil || validated == nil {
				t.Fatalf("structural validation must not depend on the request's routing decision: %v", err)
			}
			// Only simulate native application of the authorized case. Manager
			// must reject the fixed-routing case before returning a result.
			if routing == "optimize" {

				updated, err := applyResponseForTest(validated)
				if err != nil {
					t.Fatal(err)
				}

				expected := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
				expected.Streams[0].Configuration.StreamId = expected.Streams[0].Definition.StreamId
				expected.Streams[0].Configuration.Path[0].EgressPortId = "s1-alt"
				expected.Streams[0].Configuration.Path[1].IngressPortId = "s2-alt"

				if !proto.Equal(updated, expected) {
					t.Fatal("incorrect path replacement or unrelated changes")
				}
			}

			if !proto.Equal(original, before) {
				t.Fatal("original FPM was modified")
			}
		})
	}
}
