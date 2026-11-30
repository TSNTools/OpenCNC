package requestadapter

import (
	"encoding/json"
	"strings"
	"testing"

	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"
)

func TestBuildOptimizerRequestV13(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)
	task := &optimizationcontract.OptimizationTask{
		TaskId:  "task-001",
		Intent:  optimizationcontract.Intent_INITIAL_CONFIGURATION,
		Trigger: optimizationcontract.Trigger_USER_REQUEST,
	}
	key := StreamKey("02:00:00:00:00:01", 1)
	data, err := BuildOptimizerRequest(task, model, loadV13Schema(t), RequestOptions{
		Mechanisms:     []MechanismSelection{{Name: "CBS"}},
		TrafficClasses: []string{"M1"},
		Streams: map[string]StreamOptions{
			key: {Routing: "optimize", Scheduling: "optimize"},
		},
		AdditionalCapabilities: map[string]any{"devices": []any{
			map[string]any{"nodeId": "SW1", "ports": map[string]any{
				"P2": map[string]any{"mechanisms": map[string]any{
					"CBS": map[string]any{"supportedQueues": []any{5, 6}},
					"TAS": map[string]any{"maxGclEntries": 512},
				}},
			}},
		}},
		Metadata: map[string]any{"source": "OpenCNC"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var request map[string]any
	if err := json.Unmarshal(data, &request); err != nil {
		t.Fatal(err)
	}
	if request["schemaVersion"] != "1.4" || request["operation"] != "configuration" {
		t.Fatalf("unexpected root fields: %s", data)
	}
	optTask := request["optimizationTask"].(map[string]any)
	if optTask["taskId"] != "task-001" {
		t.Fatal("task mapping missing")
	}
	if optTask["scope"].(map[string]any)["trafficClasses"].([]any)[0] != "M1" {
		t.Fatal("traffic class extension missing")
	}
	stream := request["forwardingPlane"].(map[string]any)["streams"].([]any)[0].(map[string]any)
	if stream["definition"].(map[string]any)["id"] != key {
		t.Fatal("stream ID not mapped")
	}
	caps := request["capabilities"].(map[string]any)["devices"].([]any)
	var supportedQueues bool
	for _, item := range caps {
		device := item.(map[string]any)
		if device["nodeId"] != "SW1" {
			continue
		}
		ports := device["ports"].(map[string]any)
		cbsp2 := ports["P2"].(map[string]any)["mechanisms"].(map[string]any)["CBS"].(map[string]any)
		supportedQueues = len(cbsp2["supportedQueues"].([]any)) == 2
		mechanisms := ports["P2"].(map[string]any)["mechanisms"].(map[string]any)

		tas := mechanisms["TAS"].(map[string]any)
		if tas["maxGclEntries"] != float64(512) {
			t.Fatalf("TAS maxGclEntries not merged: %v", tas)
		}

		if tas["supported"] != true {
			t.Fatal("existing TAS support flag was lost")
		}

		if cbsp2["supported"] != true {
			t.Fatal("existing CBS support flag was lost")
		}
	}
	if !supportedQueues {
		t.Fatal("external capability inventory merge failed")
	}
}

func TestBuildRequestRejectsMissingMechanisms(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)

	requestJSON, err := BuildOptimizerRequest(
		&optimizationcontract.OptimizationTask{
			TaskId: "task-1",
			Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
		},
		model,
		loadV13Schema(t),
		RequestOptions{
			Streams: map[string]StreamOptions{
				StreamKey("02:00:00:00:00:01", 1): {
					Routing: "optimize",
				},
			},
		},
	)

	if err != nil {
		t.Fatalf("request construction failed: %v", err)
	}
	err = ValidateOptimizerRequest(requestJSON)

	if err == nil || !strings.Contains(err.Error(), "mechanism") {
		t.Fatalf("expected missing mechanism error, got %v", err)
	}
}
func TestBuildRequestRequiresChangePolicy(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)
	requestJSON, err := BuildOptimizerRequest(&optimizationcontract.OptimizationTask{
		TaskId: "task-2", Intent: optimizationcontract.Intent_ADD_STREAM,
	}, model, loadV13Schema(t), RequestOptions{
		Mechanisms: []MechanismSelection{{Name: "TAS"}},
	})
	if err != nil {
		t.Fatalf("request construction failed: %v", err)
	}
	err = ValidateOptimizerRequest(requestJSON)

	if err == nil || !strings.Contains(err.Error(), "changePolicy") {
		t.Fatalf("expected missing changePolicy error, got %v", err)
	}
}

func TestBuildRequestRequiresFRERPolicy(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)

	requestJSON, err := BuildOptimizerRequest(
		&optimizationcontract.OptimizationTask{
			TaskId: "task-3",
			Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
		},
		model,
		loadV13Schema(t),
		RequestOptions{
			Mechanisms: []MechanismSelection{{Name: "FRER"}},
			Streams: map[string]StreamOptions{
				StreamKey("02:00:00:00:00:01", 1): {
					Routing: "optimize",
				},
			},
		},
	)

	if err != nil {
		t.Fatalf("request construction failed: %v", err)
	}
	err = ValidateOptimizerRequest(requestJSON)

	if err == nil || !strings.Contains(err.Error(), "reliability") {
		t.Fatalf("expected missing reliability error, got %v", err)
	}
}
func TestBuildRequestRejectsUnknownStreamOption(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)
	_, err := BuildOptimizerRequest(&optimizationcontract.OptimizationTask{
		TaskId: "task-4", Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
	}, model, loadV13Schema(t), RequestOptions{
		Mechanisms: []MechanismSelection{{Name: "CBS"}},
		Streams:    map[string]StreamOptions{"f1": {Routing: "fixed"}},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown derived stream ID") {
		t.Fatalf("expected stream ID error, got %v", err)
	}
}

func TestBuildRequestRejectsPlacementWithoutApplications(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)
	key := StreamKey("02:00:00:00:00:01", 1)
	requestJSON, err := BuildOptimizerRequest(&optimizationcontract.OptimizationTask{
		TaskId: "task-6", Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
	}, model, loadV13Schema(t), RequestOptions{
		Mechanisms: []MechanismSelection{{Name: "TAS"}},
		Streams: map[string]StreamOptions{
			key: {Routing: "optimize", Scheduling: "optimize", Placement: "optimize", TalkerApplicationID: "camera1", ListenerApplicationIDs: []string{"controller1"}},
		},
	})
	if err != nil {
		t.Fatalf("request construction failed: %v", err)
	}
	err = ValidateOptimizerRequest(requestJSON)

	if err == nil || !strings.Contains(err.Error(), "applications") {
		t.Fatalf("expected missing applications error, got %v", err)
	}
}

// p2Forwarding builds a minimal already-projected v1.4 stream for policy tests.
// This deliberately exercises the Go Bridge policy without needing a running CNC.
func p2Forwarding(id string, hasPath bool) map[string]any {
	stream := map[string]any{
		"definition":    map[string]any{"id": id},
		"configuration": map[string]any{},
	}
	if hasPath {
		stream["configuration"].(map[string]any)["path"] = []any{map[string]any{"hopNumber": 0}}
	}
	return map[string]any{"streams": []any{stream}}
}

func p2Decisions(t *testing.T, forwarding map[string]any) map[string]any {
	t.Helper()
	streams := forwarding["streams"].([]any)
	return streams[0].(map[string]any)["decisionVariables"].(map[string]any)
}

func TestP2DefaultsForExistingRoute(t *testing.T) {
	forwarding := p2Forwarding("02:00:00:00:00:01/1", true)
	if err := applyStreamOptions(forwarding, nil); err != nil {
		t.Fatal(err)
	}
	decisions := p2Decisions(t, forwarding)
	if decisions["routing"] != "optimize" || decisions["scheduling"] != "optimize" || decisions["placement"] != "fixed" {
		t.Fatalf("incorrect P2 defaults: %v", decisions)
	}
}

func TestP2AllowsDefaultOptimizeWithoutRoute(t *testing.T) {
	forwarding := p2Forwarding("02:00:00:00:00:01/1", false)

	if err := applyStreamOptions(forwarding, nil); err != nil {
		t.Fatal(err)
	}

	decisions := p2Decisions(t, forwarding)

	if decisions["routing"] != "optimize" {
		t.Fatalf("expected optimize routing, got %v", decisions)
	}
}

func TestP2ExplicitRoutingOverrideAndPartialDefaults(t *testing.T) {
	id := "02:00:00:00:00:01/1"
	forwarding := p2Forwarding(id, false)
	if err := applyStreamOptions(forwarding, map[string]StreamOptions{
		id: {Routing: "optimize", Scheduling: "preserve"},
	}); err != nil {
		t.Fatal(err)
	}
	decisions := p2Decisions(t, forwarding)
	if decisions["routing"] != "optimize" || decisions["scheduling"] != "preserve" || decisions["placement"] != "fixed" {
		t.Fatalf("explicit options should override only supplied fields: %v", decisions)
	}
}

func TestP2UsesDefaultForAllStreams(t *testing.T) {
	id1, id2 := "02:00:00:00:00:01/1", "02:00:00:00:00:01/2"
	forwarding := p2Forwarding(id1, true)
	forwarding["streams"] = append(forwarding["streams"].([]any),
		map[string]any{"definition": map[string]any{"id": id2}, "configuration": map[string]any{}})
	if err := applyStreamOptions(forwarding, map[string]StreamOptions{
		id2: {Routing: "optimize"},
	}); err != nil {
		t.Fatal(err)
	}
	first := p2Decisions(t, forwarding)
	second := forwarding["streams"].([]any)[1].(map[string]any)["decisionVariables"].(map[string]any)
	if first["routing"] != "optimize" || second["routing"] != "optimize" || second["scheduling"] != "optimize" || second["placement"] != "fixed" {
		t.Fatalf("per-stream defaults or overrides incorrect: %v, %v", first, second)
	}
}

func TestP2UnknownStreamOptionRejectedBeforeMissingPath(t *testing.T) {
	forwarding := p2Forwarding("02:00:00:00:00:01/1", false)
	err := applyStreamOptions(forwarding, map[string]StreamOptions{
		"unknown": {Routing: "optimize"},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown derived stream ID") {
		t.Fatalf("expected unknown stream ID rejection, got %v", err)
	}
}

func TestB4ChangePolicyFalseAndAbsent(t *testing.T) {
	task := &optimizationcontract.OptimizationTask{
		TaskId: "b4-test",
		ChangePolicy: &optimizationcontract.ChangePolicy{
			AllowPathChanges: false,
		},
	}

	result, err := ExtractOptimizationTask(task)
	if err != nil {
		t.Fatal(err)
	}

	policy := result["changePolicy"].(map[string]any)

	if value, exists := policy["allowPathChanges"]; !exists || value != false {
		t.Fatalf("expected allowPathChanges=false, got %v", value)
	}

	task.ChangePolicy = nil

	result, err = ExtractOptimizationTask(task)
	if err != nil {
		t.Fatal(err)
	}

	if _, exists := result["changePolicy"]; exists {
		t.Fatal("absent changePolicy should be omitted")
	}
}
func TestB4ObjectiveAndConstraintZeros(t *testing.T) {
	task := &optimizationcontract.OptimizationTask{
		TaskId: "b4-zero-test",
		Objectives: []*optimizationcontract.Objective{
			{
				Metric:   optimizationcontract.Metric_MINIMIZE_LATENCY,
				Priority: 0,
				Weight:   0,
			},
		},
		Constraints: []*optimizationcontract.Constraint{
			{
				Type: &optimizationcontract.Type{
					Id: optimizationcontract.TypeId_MAX_JITTER,
				},
				Value: 0,
			},
		},
	}

	result, err := ExtractOptimizationTask(task)
	if err != nil {
		t.Fatal(err)
	}

	objectives := result["objectives"].([]map[string]any)
	if objectives[0]["priority"] != int32(0) ||
		objectives[0]["weight"] != float64(0) {
		t.Fatal("objective zero values were not preserved")
	}

	constraints := result["constraints"].([]map[string]any)
	if constraints[0]["value"] != float64(0) {
		t.Fatal("constraint zero value was not preserved")
	}
}

// This verifies the adapter's decision flags, not yet that the optimizer enforces a fixed schedule.
func TestB6MixedPerStreamDecisions(t *testing.T) {
	id1 := "02:00:00:00:00:01/1"
	id2 := "02:00:00:00:00:01/2"

	forwarding := p2Forwarding(id1, true)
	forwarding["streams"] = append(
		forwarding["streams"].([]any),
		map[string]any{
			"definition":    map[string]any{"id": id2},
			"configuration": map[string]any{},
		},
	)

	err := applyStreamOptions(
		forwarding,
		map[string]StreamOptions{
			id2: {
				Routing:    "optimize",
				Scheduling: "fixed",
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	streams := forwarding["streams"].([]any)
	first := streams[0].(map[string]any)["decisionVariables"].(map[string]any)
	second := streams[1].(map[string]any)["decisionVariables"].(map[string]any)

	if first["routing"] != "optimize" ||
		first["scheduling"] != "optimize" ||
		first["placement"] != "fixed" {
		t.Fatalf("unexpected first stream decisions: %v", first)
	}

	if second["routing"] != "optimize" ||
		second["scheduling"] != "fixed" ||
		second["placement"] != "fixed" {
		t.Fatalf("unexpected second stream decisions: %v", second)
	}
}

// to verify that an existing stream can be marked for modification while its route and scheduling decisions remain preserve.
func TestB6ReconfigurationDecisions(t *testing.T) {
	id := "02:00:00:00:00:01/1"
	forwarding := p2Forwarding(id, true)

	err := applyStreamOptions(
		forwarding,
		map[string]StreamOptions{
			id: {
				Routing:    "preserve",
				Scheduling: "preserve",
				Placement:  "fixed",
				Change:     "modify",
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	stream := forwarding["streams"].([]any)[0].(map[string]any)
	decisions := stream["decisionVariables"].(map[string]any)

	if decisions["routing"] != "preserve" ||
		decisions["scheduling"] != "preserve" ||
		decisions["placement"] != "fixed" {
		t.Fatalf("unexpected decisions: %v", decisions)
	}

	if stream["change"] != "modify" {
		t.Fatalf("expected change=modify, got %v", stream["change"])
	}
}

// This will verify the adapter's zero-value conversion. It will not prove that the optimizer prevents changes when the fields are omitted. That still requires a receiving-side check.
func TestB4ZeroChangeLimitsPreserved(t *testing.T) {
	task := &optimizationcontract.OptimizationTask{
		TaskId:       "b4-zero-limits",
		ChangePolicy: &optimizationcontract.ChangePolicy{},
	}

	result, err := ExtractOptimizationTask(task)
	if err != nil {
		t.Fatal(err)
	}

	policy := result["changePolicy"].(map[string]any)

	for _, field := range []string{
		"maxChangedStreams",
		"maxConfigurationChanges",
	} {
		value, exists := policy[field]

		if !exists {
			t.Fatalf("%s must be present", field)
		}

		if value != uint32(0) {
			t.Fatalf("%s must be zero, got %v", field, value)
		}
	}
}

func TestP2RejectsExplicitFixedOrPreserveWithoutRoute(t *testing.T) {
	key := StreamKey("02:00:00:00:00:01", 1)

	for _, routing := range []string{"fixed", "preserve"} {
		t.Run(routing, func(t *testing.T) {
			model := parseForwardingPlane(t, testForwardingPlane)

			requestJSON, err := BuildOptimizerRequest(
				&optimizationcontract.OptimizationTask{
					TaskId: "missing-route",
					Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
				},
				model,
				loadV13Schema(t),
				RequestOptions{
					Mechanisms: []MechanismSelection{{Name: "TAS"}},
					Streams: map[string]StreamOptions{
						key: {Routing: routing},
					},
				},
			)

			if err != nil {
				t.Fatalf("request construction failed: %v", err)
			}
			err = ValidateOptimizerRequest(requestJSON)

			if err == nil || !strings.Contains(
				err.Error(), "Contract v1.4 validation failed",
			) {
				t.Fatalf("expected shared validation error, got %v", err)
			}
		})
	}
}

// Verify that all five invalid inputs are rejected by the shared validator, rather than by the extraction function.
func TestSharedTaskValidation(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*optimizationcontract.OptimizationTask)
		field  string
	}{
		{
			name: "InvalidMetric",
			modify: func(task *optimizationcontract.OptimizationTask) {
				task.Objectives[0].Metric =
					optimizationcontract.Metric_METRIC_UNSPECIFIED
			},
			field: "metric",
		},
		{
			name: "NegativePriority",
			modify: func(task *optimizationcontract.OptimizationTask) {
				task.Objectives[0].Priority = -1
			},
			field: "priority",
		},
		{
			name: "NegativeWeight",
			modify: func(task *optimizationcontract.OptimizationTask) {
				task.Objectives[0].Weight = -1
			},
			field: "weight",
		},
		{
			name: "InvalidConstraintType",
			modify: func(task *optimizationcontract.OptimizationTask) {
				task.Constraints[0].Type.Id =
					optimizationcontract.TypeId_TYPE_UNSPECIFIED
			},
			field: "type",
		},
		{
			name: "MissingTaskID",
			modify: func(task *optimizationcontract.OptimizationTask) {
				task.TaskId = ""
			},
			field: "taskId",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			model := parseForwardingPlane(t, testForwardingPlane)

			task := &optimizationcontract.OptimizationTask{
				TaskId: "validation-test",
				Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
				Objectives: []*optimizationcontract.Objective{
					{
						Metric: optimizationcontract.Metric_MINIMIZE_LATENCY,
					},
				},
				Constraints: []*optimizationcontract.Constraint{
					{
						Type: &optimizationcontract.Type{
							Id: optimizationcontract.TypeId_MAX_JITTER,
						},
						Value: 1000,
					},
				},
			}

			tc.modify(task)

			requestJSON, err := BuildOptimizerRequest(
				task,
				model,
				loadV13Schema(t),
				RequestOptions{
					Mechanisms: []MechanismSelection{
						{Name: "CBS"},
					},
				},
			)

			if err != nil {
				t.Fatalf("request construction failed: %v", err)
			}
			err = ValidateOptimizerRequest(requestJSON)

			if err == nil ||
				!strings.Contains(err.Error(), "Contract v1.4 validation failed") ||
				!strings.Contains(err.Error(), tc.field) {
				t.Fatalf("expected shared validation error for %s, got %v",
					tc.field, err)
			}
		})
	}
}
