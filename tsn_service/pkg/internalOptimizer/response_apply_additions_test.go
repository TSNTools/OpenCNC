package internalOptimizer

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	streamconfig "OpenCNC/common/structures/stream_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"OpenCNC/common/structures/qbv"

	tsncontracts "github.com/Kashaf14/OaaS-contracts-and-validation"
	"google.golang.org/protobuf/proto"
)

// Native application regression, not end-to-end proof. The shared contract
// has a separate validator; validatedFixture deliberately assumes its success.
func stagedTwoStreamOriginal() *forwardingplane.ForwardingPlaneModel {
	original := nativeRouteApplyOriginal()
	second := original.Streams[1]
	second.Definition.TalkerNodeId = "ES1"
	second.Definition.ListenerNodeIds = []string{"ES4"}
	second.Definition.TrafficClassId = "M1"
	second.Configuration = &streamconfig.StreamConfiguration{Description: "keep-second"}
	unrelated := proto.Clone(second).(*forwardingplane.StreamModel)
	unrelated.Definition.StreamId.MacAddress = "02:00:00:00:00:03"
	unrelated.Definition.StreamId.UniqueId = 9
	unrelated.Definition.Description = "unrelated-existing"
	unrelated.Configuration.Description = "untouched"
	original.Streams = append(original.Streams, unrelated)
	return original
}

func stagedTwoStreamResponse() map[string]any {
	entry := func(mac string, unique int, pcp int, enabled bool) map[string]any {
		return map[string]any{
			"definition": map[string]any{
				"id":           mac + "/" + strconv.Itoa(unique),
				"streamId":     map[string]any{"macAddress": mac, "uniqueId": unique},
				"talkerNodeId": "ES1", "listenerNodeIds": []string{"ES4"},
				"trafficClassId":            "M1",
				"trafficSpec":               map[string]any{"maxFrameSize": 128, "intervalNs": 1000000, "maxIntervalFrames": 1},
				"userToNetworkRequirements": map[string]any{"maxLatencyNs": 1000000},
			},
			"configuration": map[string]any{
				"pcp": pcp, "enabled": enabled, "queueAssignments": []any{},
				"path": []any{map[string]any{
					"hopNumber": 0, "bridgeId": "SW1", "ingressPortId": "P1", "egressPortId": "P4",
				}},
			},
		}
	}
	return map[string]any{
		"status": "success",
		"solution": map[string]any{"changes": map[string]any{
			"streamAdditions": []any{
				entry("02:00:00:00:00:01", 7, 5, true),
				entry("02:00:00:00:00:02", 8, 7, false),
			},
		}},
	}
}

func stagedAdditionChanges(result map[string]any) map[string]any {
	return result["solution"].(map[string]any)["changes"].(map[string]any)
}
func stagedAdditionItems(result map[string]any) []any {
	return stagedAdditionChanges(result)["streamAdditions"].([]any)
}
func stagedAdditionConfig(result map[string]any, index int) map[string]any {
	return stagedAdditionItems(result)[index].(map[string]any)["configuration"].(map[string]any)
}
func stagedAdditionDefinition(result map[string]any, index int) map[string]any {
	return stagedAdditionItems(result)[index].(map[string]any)["definition"].(map[string]any)
}
func marshalStagedResponse(t *testing.T, result map[string]any) string {
	t.Helper()
	payload, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

func TestApplyStagedAdditionsTwoStreamsNoDuplicatesAndPreservation(t *testing.T) {
	original := stagedTwoStreamOriginal()
	original.Streams[0].Configuration.VlanId = proto.Uint32(100)
	original.Streams[1].Configuration.VlanId = proto.Uint32(200)
	before := proto.Clone(original)
	result := stagedTwoStreamResponse()
	stagedAdditionConfig(result, 0)["vlanId"] = 100
	// The second addition omits vlanId; its saved VLAN must also be preserved.
	payload := marshalStagedResponse(t, result)
	got, err := applyResponseForTest(validatedFixture(original, payload))
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(before, original) {
		t.Fatal("application modified preserved original")
	}
	if len(got.Streams) != len(original.Streams) {
		t.Fatal("staged additions were duplicated or dropped")
	}

	expected := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	for _, index := range []int{0, 1} {
		expected.Streams[index].Configuration.StreamId = expected.Streams[index].Definition.StreamId
		expected.Streams[index].Configuration.Path = []*streamconfig.StreamHop{{
			HopNumber: 0, BridgeId: "SW1", IngressPortId: "P1", EgressPortId: "P4",
		}}
	}
	expectedPCP := uint32(7)
	expected.Streams[1].Configuration.Pcp = &expectedPCP
	if !proto.Equal(got, expected) {
		t.Fatal("updated CNC model differs from expected identity, path and PCP reconciliation")
	}
	if !proto.Equal(got.Streams[2], original.Streams[2]) {
		t.Fatal("unrelated existing stream was modified")
	}
}

func TestApplyStagedAdditionsCreatesMissingNativeConfiguration(t *testing.T) {
	original := stagedTwoStreamOriginal()
	original.Streams[1].Configuration = nil
	before := proto.Clone(original)
	got, err := applyResponseForTest(validatedFixture(original, marshalStagedResponse(t, stagedTwoStreamResponse())))
	if err != nil {
		t.Fatal(err)
	}
	cfg := got.GetStreams()[1].GetConfiguration()
	if cfg == nil || cfg.GetPcp() != 7 || len(cfg.GetPath()) != 1 ||
		!proto.Equal(cfg.GetStreamId(), original.GetStreams()[1].GetDefinition().GetStreamId()) {
		t.Fatal("new configuration must include the validated PCP, path and composite identity")
	}
	if !proto.Equal(original, before) {
		t.Fatal("original mutated")
	}
}

func TestApplyStagedAdditionsCombinedWithCBS(t *testing.T) {
	original := stagedTwoStreamOriginal()
	before := proto.Clone(original)
	result := stagedTwoStreamResponse()
	var cbs map[string]any
	if err := json.Unmarshal([]byte(cbsUpdateFixture), &cbs); err != nil {
		t.Fatal(err)
	}
	stagedAdditionChanges(result)["configuration"] = stagedAdditionChanges(cbs)["configuration"]
	got, err := applyResponseForTest(validatedFixture(original, marshalStagedResponse(t, result)))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Streams) != len(original.Streams) || len(got.Streams[0].GetConfiguration().GetPath()) != 1 ||
		len(got.Streams[1].GetConfiguration().GetPath()) != 1 {
		t.Fatal("CBS plus additions lost paths or duplicated streams")
	}
	if got.Streams[1].GetConfiguration().GetPcp() != 7 {
		t.Fatal("request-only PCP overlay lost")
	}
	if got.Configuration == nil || findQueueInTest(t, got, "SW1", "P4", 5).GetCbs()[0].GetAdminIdleSlopeBps() != 12000000 {
		t.Fatal("CBS updates lost")
	}
	if !proto.Equal(before, original) {
		t.Fatal("combined application mutated original")
	}
}

func TestApplyStagedAdditionsRejectsInvalidWithoutMutation(t *testing.T) {
	cases := []struct {
		name     string
		mutate   func(map[string]any, *forwardingplane.ForwardingPlaneModel)
		expected string
	}{
		{"duplicate response addition", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			items := stagedAdditionItems(r)
			stagedAdditionChanges(r)["streamAdditions"] = append(items, items[0])
		}, "duplicate staged stream addition"},
		{"unknown original identity", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			stagedAdditionDefinition(r, 1)["streamId"].(map[string]any)["uniqueId"] = 99
		}, "was not staged"},
		{"duplicate original identity", func(_ map[string]any, fpm *forwardingplane.ForwardingPlaneModel) {
			fpm.Streams = append(fpm.Streams, proto.Clone(fpm.Streams[0]).(*forwardingplane.StreamModel))
		}, "duplicate native stream"},
		{"conflicting original PCP", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			stagedAdditionConfig(r, 0)["pcp"] = 6
		}, "conflicting native PCP"},
		{"conflicting original VLAN", func(r map[string]any, fpm *forwardingplane.ForwardingPlaneModel) {
			fpm.Streams[0].Configuration.VlanId = proto.Uint32(100)
			stagedAdditionConfig(r, 0)["vlanId"] = 200
		}, "conflicting native VLAN"},
		{"missing original VLAN", func(r map[string]any, fpm *forwardingplane.ForwardingPlaneModel) {
			fpm.Streams[1].Configuration.VlanId = nil
			stagedAdditionConfig(r, 1)["vlanId"] = 100
		}, "saved native VLAN is absent"},
		{"unexpected configuration field", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			stagedAdditionConfig(r, 1)["unexpectedField"] = 100
		}, "unknown field"},
		{"missing path", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			delete(stagedAdditionConfig(r, 0), "path")
		}, "staged stream requires a nonempty path"},
		{"incorrect native hop", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			hops := stagedAdditionConfig(r, 0)["path"].([]any)
			hops[0].(map[string]any)["hopNumber"] = 7
		}, "invalid stream hop"},
		{"mismatched native endpoint", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			stagedAdditionDefinition(r, 0)["talkerNodeId"] = "other"
		}, "incompatible talker endpoint"},
		{"unsupported logical placement", func(r map[string]any, _ *forwardingplane.ForwardingPlaneModel) {
			stagedAdditionDefinition(r, 0)["talkerApplicationId"] = "app1"
		}, "unsupported stream definition fields"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			original := stagedTwoStreamOriginal()
			result := stagedTwoStreamResponse()
			tc.mutate(result, original)
			before := proto.Clone(original)
			got, err := applyResponseForTest(validatedFixture(original, marshalStagedResponse(t, result)))
			if err == nil || got != nil || !strings.Contains(err.Error(), tc.expected) {
				t.Fatalf("expected error containing %q, got model=%v err=%v", tc.expected, got, err)
			}
			if !proto.Equal(original, before) {
				t.Fatal("failed application mutated preserved original")
			}
		})
	}
}

func TestApplyStagedAdditionsAtomicOnBadCBSAfterRoutes(t *testing.T) {
	original := stagedTwoStreamOriginal()
	before := proto.Clone(original)
	result := stagedTwoStreamResponse()
	var cbs map[string]any
	if err := json.Unmarshal([]byte(cbsUpdateFixture), &cbs); err != nil {
		t.Fatal(err)
	}
	config := stagedAdditionChanges(cbs)["configuration"].(map[string]any)
	config["nodeConfigs"].([]any)[0].(map[string]any)["nodeId"] = "not-a-node"
	stagedAdditionChanges(result)["configuration"] = config
	got, err := applyResponseForTest(validatedFixture(original, marshalStagedResponse(t, result)))
	if err == nil || got != nil || !strings.Contains(err.Error(), "unknown physical node") {
		t.Fatalf("expected atomic rejection; result=%v err=%v", got, err)
	}
	if !proto.Equal(before, original) {
		t.Fatal("bad CBS after routes modified original")
	}
}

func TestApplyStagedAdditionsWithTransmissionOffsets(t *testing.T) {
	original := stagedTwoStreamOriginal()
	before := proto.Clone(original)
	result := stagedTwoStreamResponse()

	stagedAdditionConfig(result, 0)["timeAwareOffsetNs"] = 0
	stagedAdditionConfig(result, 1)["timeAwareOffsetNs"] = 5000

	got, err := applyResponseForTest(
		validatedFixture(original, marshalStagedResponse(t, result)),
	)
	if err != nil {
		t.Fatal(err)
	}

	for i, expected := range []uint64{0, 5000} {
		offset := got.Streams[i].Configuration.TimeAwareOffsetNs

		if offset == nil || *offset != expected {
			t.Fatalf("stream %d: expected offset %d", i, expected)
		}
	}

	if !proto.Equal(original, before) {
		t.Fatal("original FPM was modified")
	}
}

// This tests both situations:
// - P4 → P4: existing path remains unchanged.
// - P5 → P4: existing path is replaced.
func TestApplyStagedAdditionsWithExistingPaths(t *testing.T) {
	for _, existingPort := range []string{"P4", "P5"} {
		t.Run(existingPort, func(t *testing.T) {
			original := stagedTwoStreamOriginal()

			original.Streams[0].Configuration.Path =
				[]*streamconfig.StreamHop{{
					HopNumber:     0,
					BridgeId:      "SW1",
					IngressPortId: "P1",
					EgressPortId:  existingPort,
				}}

			before := proto.Clone(original)
			result := stagedTwoStreamResponse()

			got, err := applyResponseForTest(
				validatedFixture(original,
					marshalStagedResponse(t, result)),
			)
			if err != nil {
				t.Fatal(err)
			}

			path := got.Streams[0].Configuration.GetPath()
			if len(path) != 1 || path[0].GetEgressPortId() != "P4" {
				t.Fatal("returned path was not applied correctly")
			}

			if !proto.Equal(original, before) {
				t.Fatal("original FPM was modified")
			}
		})
	}
}

func TestApplyCombinedGCLAndStreamUpdates(t *testing.T) {
	original := stagedTwoStreamOriginal()
	original.Streams[0].Configuration.TimeAwareOffsetNs =
		proto.Uint64(1000)

	before := proto.Clone(original)
	result := stagedTwoStreamResponse()
	changes := stagedAdditionChanges(result)

	// Only the second stream is newly added.
	changes["streamAdditions"] = stagedAdditionItems(result)[1:]
	stagedAdditionConfig(result, 0)["timeAwareOffsetNs"] = 5000
	stagedAdditionConfig(result, 0)["queueAssignments"] = []any{
		map[string]any{"egressPortId": "P4", "queueId": 7},
	}

	// Update the existing stream.
	changes["streams"] = []any{
		map[string]any{
			"streamId": map[string]any{
				"macAddress": "02:00:00:00:00:01",
				"uniqueId":   7,
			},
			"configuration": map[string]any{
				"timeAwareOffsetNs": 2000,
			},
		},
	}

	// Replace the existing GCL.
	changes["configuration"] = map[string]any{
		"nodeConfigs": []any{
			map[string]any{
				"nodeId": "SW1",
				"portConfigs": []any{
					map[string]any{
						"portId": "P4",
						"gcl": map[string]any{
							"cycleTime":  1000000,
							"adminState": "ENABLED",
							"entries": []any{
								map[string]any{
									"index":        0,
									"timeInterval": 1000000,
									"gateStates":   "CQ==",
								},
							},
						},
					},
				},
			},
		},
	}

	updated, err := applyResponseForTest(
		validatedFixture(original,
			marshalStagedResponse(t, result)),
	)
	if err != nil {
		t.Fatal(err)
	}

	expected := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)

	expected.Streams[0].Configuration.TimeAwareOffsetNs =
		proto.Uint64(2000)

	expected.Streams[1].Configuration.StreamId = expected.Streams[1].Definition.StreamId
	expected.Streams[1].Configuration.TimeAwareOffsetNs =
		proto.Uint64(5000)

	expected.Streams[1].Configuration.Pcp = proto.Uint32(7)
	expected.Streams[1].Configuration.QueueAssignments = []*streamconfig.QueueAssignment{
		{EgressPortId: "P4", QueueId: 7},
	}

	expected.Streams[1].Configuration.Path =
		[]*streamconfig.StreamHop{
			{
				HopNumber:     0,
				BridgeId:      "SW1",
				IngressPortId: "P1",
				EgressPortId:  "P4",
			},
		}

	expected.Configuration.NodeConfigs[0].PortConfigs[0].Gcl =
		&qbv.GateControlList{
			CycleTime:  1000000,
			AdminState: qbv.AdminState_ENABLED,
			Entries: []*qbv.GateControlEntry{
				{
					Index:        0,
					TimeInterval: 1000000,
					GateStates:   []byte{9},
				},
			},
		}

	if !proto.Equal(updated, expected) {
		t.Fatal("combined GCL and stream application failed")
	}

	if !proto.Equal(original, before) {
		t.Fatal("original FPM was modified")
	}
}

func TestApplyStagedAdditionsPreservesQueueAssignments(t *testing.T) {
	original := stagedTwoStreamOriginal()

	original.Streams[0].Configuration.QueueAssignments =
		[]*streamconfig.QueueAssignment{
			{
				EgressPortId: "P4",
				QueueId:      5,
			},
		}

	before := proto.Clone(original)
	result := stagedTwoStreamResponse()

	stagedAdditionConfig(result, 0)["queueAssignments"] = []any{
		map[string]any{
			"egressPortId": "P4",
			"queueId":      5,
		},
	}

	updated, err := applyResponseForTest(
		validatedFixture(original,
			marshalStagedResponse(t, result)),
	)
	if err != nil {
		t.Fatal(err)
	}

	queues := updated.Streams[0].Configuration.GetQueueAssignments()

	if len(queues) != 1 ||
		!proto.Equal(queues[0],
			original.Streams[0].Configuration.QueueAssignments[0]) {
		t.Fatal("existing queue assignments were not preserved")
	}

	if !proto.Equal(original, before) {
		t.Fatal("original FPM was modified")
	}
}

// Verify replacement, clearing, omission and rejection of unsafe native mappings.
func TestApplyStagedAdditionsQueueAssignmentChanges(t *testing.T) {
	cases := []struct {
		name    string
		queues  []any
		want    *uint32
		wantErr bool
	}{
		{"changed queue to zero", []any{map[string]any{"egressPortId": "P4", "queueId": 0}}, proto.Uint32(0), false},
		{"removed assignment", []any{}, nil, false},
		{"omitted assignments", nil, proto.Uint32(5), false},
		{"port not on path", []any{map[string]any{"egressPortId": "P5", "queueId": 5}}, nil, true},
		{"queue outside physical range", []any{map[string]any{"egressPortId": "P4", "queueId": 8}}, nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			original := stagedTwoStreamOriginal()
			original.Streams[0].Configuration.QueueAssignments = []*streamconfig.QueueAssignment{
				{EgressPortId: "P4", QueueId: 5},
			}
			before := proto.Clone(original)
			result := stagedTwoStreamResponse()
			if tc.queues == nil {
				delete(stagedAdditionConfig(result, 0), "queueAssignments")
			} else {
				stagedAdditionConfig(result, 0)["queueAssignments"] = tc.queues
			}

			updated, err := applyResponseForTest(
				validatedFixture(original, marshalStagedResponse(t, result)),
			)
			if tc.wantErr {
				if err == nil || updated != nil || !strings.Contains(err.Error(), "queue assignment") {
					t.Fatalf("expected unsafe queue assignment rejection, got %v", err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				queues := updated.Streams[0].Configuration.GetQueueAssignments()
				if tc.want == nil {
					if len(queues) != 0 {
						t.Fatal("expected assignments to be cleared")
					}
				} else if len(queues) != 1 || queues[0].GetEgressPortId() != "P4" ||
					queues[0].GetQueueId() != *tc.want {
					t.Fatal("incorrect queue assignment")
				}
			}
			if !proto.Equal(original, before) {
				t.Fatal("original FPM was modified")
			}
		})
	}
}

// Range checking is performed by the shared response schema, not native application.
func TestSharedResponseSchemaRejectsOutOfRangeAdditionPCP(t *testing.T) {
	var response map[string]any
	if err := json.Unmarshal([]byte(successfulNoChangeCBSResponse), &response); err != nil {
		t.Fatal(err)
	}
	response["solution"].(map[string]any)["changes"] = stagedAdditionChanges(stagedTwoStreamResponse())
	response["outcome"].(map[string]any)["configurationChanged"] = true

	if err := tsncontracts.ValidateCommonResponseJSON([]byte(marshalStagedResponse(t, response))); err != nil {
		t.Fatalf("valid control response rejected: %v", err)
	}
	stagedAdditionConfig(response, 1)["pcp"] = 9
	if err := tsncontracts.ValidateCommonResponseJSON([]byte(marshalStagedResponse(t, response))); err == nil {
		t.Fatal("shared response schema accepted PCP 9")
	}
}
