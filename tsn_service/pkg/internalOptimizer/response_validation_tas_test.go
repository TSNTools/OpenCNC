package internalOptimizer

import (
	"encoding/json"
	"testing"

	"OpenCNC/common/structures/qbv"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"

	"google.golang.org/protobuf/proto"
)

func tasValidationFixture(
	t *testing.T,
	reconfiguration bool,
) ([]byte, *forwardingplane.ForwardingPlaneModel, map[string]any) {
	t.Helper()

	_, original := originalRequestAndSnapshotForResponseTest(t)

	// Declare TAS support in the synthetic topology.
	for _, node := range original.GetTopology().GetNodes() {
		for _, port := range node.GetPorts() {
			if caps := port.GetCapabilities(); caps != nil {
				caps.SupportsTas = true
				caps.SupportsTimeSync = true
			}
		}
	}

	task := &optimizationcontract.OptimizationTask{
		TaskId:  "tas-validation-test",
		Intent:  optimizationcontract.Intent_INITIAL_CONFIGURATION,
		Trigger: optimizationcontract.Trigger_USER_REQUEST,
	}

	options := requestadapter.RequestOptions{
		CNCQueuePriorityOrder: true,
		Mechanisms: []requestadapter.MechanismSelection{
			{Name: "TAS"},
		},
		Streams: make(map[string]requestadapter.StreamOptions),
	}

	// Explicitly authorize full reconfiguration in the test fixture.
	if reconfiguration {
		task.Intent = optimizationcontract.Intent_ADD_STREAM
		task.Trigger = optimizationcontract.Trigger_STREAM_ADDITION

		task.ChangePolicy = &optimizationcontract.ChangePolicy{
			AllowScheduleChanges:    true,
			PreserveExistingStreams: true,
			MaxChangedStreams:       2,
			MaxConfigurationChanges: 100,
		}

		original.Streams[0].Configuration.TimeAwareOffsetNs =
			proto.Uint64(0)

		original.Streams[1].Configuration.TimeAwareOffsetNs = nil

		// Existing schedules before reconfiguration.
		for _, node := range original.Configuration.NodeConfigs {
			for _, port := range node.PortConfigs {
				port.Gcl = &qbv.GateControlList{
					CycleTime:  1000000,
					AdminState: qbv.AdminState_ENABLED,
					Entries: []*qbv.GateControlEntry{
						{
							Index:        0,
							TimeInterval: 50000,
							GateStates:   []byte{9},
						},
						{
							Index:        1,
							TimeInterval: 950000,
							GateStates:   []byte{1},
						},
					},
				}
			}
		}
	}

	for i, stream := range original.GetStreams() {
		id := stream.GetDefinition().GetStreamId()

		key := requestadapter.StreamKey(
			id.GetMacAddress(),
			id.GetUniqueId(),
		)

		opt := requestadapter.StreamOptions{
			Routing:    "fixed",
			Scheduling: "optimize",
			Placement:  "fixed",
		}

		if reconfiguration {
			opt.Change = "none"

			if i == 1 {
				opt.Change = "add"
			}
		}

		options.Streams[key] = opt
	}

	requestFPM, err := fillMissingPCPToQueueMappings(original)
	if err != nil {
		t.Fatal(err)
	}

	requestJSON, err := requestadapter.BuildOptimizerRequest(
		task,
		requestFPM,
		requestadapter.SchemaJSON(),
		options,
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := requestadapter.ValidateOptimizerRequest(requestJSON); err != nil {
		t.Fatalf("invalid TAS test request: %v", err)
	}

	var request map[string]any
	if err := json.Unmarshal(requestJSON, &request); err != nil {
		t.Fatal(err)
	}

	// Prepare synthetic GCL updates.
	var nodes []any

	for _, node := range original.Configuration.NodeConfigs {
		var ports []any

		for _, port := range node.PortConfigs {
			ports = append(ports, map[string]any{
				"portId": port.GetPortId(),
				"gcl": map[string]any{
					"cycleTime":  1000000,
					"adminState": "ENABLED",
					"entries": []any{
						map[string]any{
							"index":        0,
							"startTimeNs":  0,
							"timeInterval": 500000,
							"gateStates":   "CQ==",
						},
						map[string]any{
							"index":        1,
							"startTimeNs":  500000,
							"timeInterval": 500000,
							"gateStates":   "AQ==",
						},
					},
				},
			})
		}

		nodes = append(nodes, map[string]any{
			"nodeId":      node.GetNodeId(),
			"portConfigs": ports,
		})
	}

	changes := map[string]any{
		"configuration": map[string]any{
			"nodeConfigs": nodes,
		},
	}

	var updates, additions []any

	streams := request["forwardingPlane"].(map[string]any)["streams"].([]any)

	for i, item := range streams {
		stream := item.(map[string]any)
		definition := stream["definition"].(map[string]any)

		offset := (i + 1) * 100000

		if reconfiguration && i == 1 {
			config := stream["configuration"].(map[string]any)
			config["timeAwareOffsetNs"] = offset

			additions = append(additions, map[string]any{
				"definition":    definition,
				"configuration": config,
			})
		} else {
			updates = append(updates, map[string]any{
				"streamId": definition["streamId"],
				"configuration": map[string]any{
					"timeAwareOffsetNs": offset,
				},
			})
		}
	}

	changes["streams"] = updates

	if len(additions) > 0 {
		changes["streamAdditions"] = additions
	}

	response := map[string]any{
		"schemaVersion": "1.3",
		"optimizer": map[string]any{
			"id":      "test-tas",
			"name":    "TAS",
			"version": "test",
		},
		"optimizedAgainst": nil,
		"status":           "success",
		"solution": map[string]any{
			"type":           "configuration",
			"representation": "partial",
			"changes":        changes,
		},
		"outcome": map[string]any{
			"feasibility":          "feasible",
			"optimality":           "notProven",
			"configurationChanged": true,
		},
		"kpis":     map[string]any{},
		"warnings": []any{},
		"errors":   []any{},
	}

	return requestJSON, original, response
}
func TestTASResponseValidation(t *testing.T) {
	cases := []struct {
		name            string
		reconfiguration bool
	}{
		{"initial_configuration", false},
		{"full_reconfiguration", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useFakeSnapshotStore(t)

			request, original, response :=
				tasValidationFixture(t, tc.reconfiguration)

			before := proto.Clone(original)

			jobID := "job-" + tc.name

			saveResponseContextForTest(
				t, jobID, request, original,
			)

			payload, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}

			validationContext, err := loadResponseValidationContext(jobID)
			if err != nil {
				t.Fatalf("load response validation context: %v", err)
			}
			validated, err := validateOptimizerPayload(payload, validationContext)
			if err != nil {
				t.Fatalf("TAS response validation failed: %v", err)
			}

			if validated == nil ||
				validated.Validation == nil ||
				!validated.Validation.Applicable {
				t.Fatal("expected applicable TAS response")
			}

			if !proto.Equal(original, before) ||
				!proto.Equal(validated.Original, before) {
				t.Fatal("validation modified the original FPM")
			}
		})
	}
}

func TestTASResponseValidationRejectsInvalidGCL(t *testing.T) {
	useFakeSnapshotStore(t)

	request, original, response :=
		tasValidationFixture(t, false)

	before := proto.Clone(original)

	saveResponseContextForTest(
		t, "job-invalid-gcl", request, original,
	)

	changes := response["solution"].(map[string]any)["changes"].(map[string]any)

	config := changes["configuration"].(map[string]any)

	node := config["nodeConfigs"].([]any)[0].(map[string]any)

	port := node["portConfigs"].([]any)[0].(map[string]any)

	gcl := port["gcl"].(map[string]any)

	// A gate interval must be strictly positive.
	gcl["entries"].([]any)[0].(map[string]any)["timeInterval"] = 0

	payload, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}

	validationContext, err := loadResponseValidationContext("job-invalid-gcl")
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload(payload, validationContext)

	if err == nil || validated != nil {
		t.Fatal("invalid GCL must be rejected")
	}

	if !proto.Equal(original, before) {
		t.Fatal("rejected response modified original FPM")
	}
}
