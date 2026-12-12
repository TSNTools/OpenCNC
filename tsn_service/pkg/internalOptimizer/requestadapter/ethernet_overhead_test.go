package requestadapter

import (
	"encoding/json"
	"strings"
	"testing"

	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"
)

// Test the serialized request so zero is not accidentally omitted.
func TestP8RequestOverheadPolicy(t *testing.T) {
	zero, eight, twelve := int64(0), int64(8), int64(12)
	key := StreamKey("02:00:00:00:00:01", 1)
	for _, tc := range []struct {
		name string
		serialization, gap *int64
		wantSerialization, wantGap float64
	}{
		{"both absent", nil, nil, 0, 0},
		{"both explicit zero", &zero, &zero, 0, 0},
		{"serialization only", &eight, nil, 8, 0},
		{"gap only", nil, &twelve, 0, 12},
		{"both nonzero", &eight, &twelve, 8, 12},
		{"explicit zero and nonzero", &zero, &twelve, 0, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := parseForwardingPlane(t, testForwardingPlane)
			data, err := BuildOptimizerRequest(
				&optimizationcontract.OptimizationTask{
					TaskId: "p8-overhead",
					Intent: optimizationcontract.Intent_INITIAL_CONFIGURATION,
					Trigger: optimizationcontract.Trigger_USER_REQUEST,
				},
				model, SchemaJSON(), RequestOptions{
					Mechanisms: []MechanismSelection{{Name: "CBS"}},
					Streams: map[string]StreamOptions{
						key: {
							Routing: "optimize",
							SerializationOverheadBytes: tc.serialization,
							InterFrameGapBytes: tc.gap,
						},
					},
				},
			)
			if err != nil {
				t.Fatal(err)
			}
			var request map[string]any
			if err := json.Unmarshal(data, &request); err != nil {
				t.Fatal(err)
			}
			stream := request["forwardingPlane"].(map[string]any)["streams"].([]any)[0].(map[string]any)
			spec := stream["definition"].(map[string]any)["trafficSpec"].(map[string]any)
			if spec["serializationOverheadBytes"] != tc.wantSerialization ||
				spec["interFrameGapBytes"] != tc.wantGap {
				t.Fatalf("unexpected overhead fields: %v", spec)
			}
			if spec["maxFrameSize"] != float64(500) ||
				spec["maxIntervalFrames"] != float64(1) ||
				spec["intervalNs"] != float64(1000000) {
				t.Fatalf("original traffic specification changed: %v", spec)
			}
		})
	}
}

func TestP8ProjectedOverheadAndOverridePrecedence(t *testing.T) {
	const id = "stream-1"
	zero := int64(0)
	spec := map[string]any{
		"maxFrameSize": int64(500),
		"serializationOverheadBytes": int64(6),
		"interFrameGapBytes": int64(10),
	}
	forwarding := map[string]any{"streams": []any{
		map[string]any{"definition": map[string]any{"id": id, "trafficSpec": spec}},
	}}
	if err := applyEthernetOverhead(forwarding, nil); err != nil {
		t.Fatal(err)
	}
	if spec["serializationOverheadBytes"] != int64(6) || spec["interFrameGapBytes"] != int64(10) {
		t.Fatalf("provided projected values were replaced: %v", spec)
	}
	if err := applyEthernetOverhead(forwarding, map[string]StreamOptions{
		id: {SerializationOverheadBytes: &zero},
	}); err != nil {
		t.Fatal(err)
	}
	if spec["serializationOverheadBytes"] != int64(0) ||
		spec["interFrameGapBytes"] != int64(10) ||
		spec["maxFrameSize"] != int64(500) {
		t.Fatalf("explicit override did not preserve unrelated values: %v", spec)
	}
}

func TestP8RejectsInvalidExplicitOverhead(t *testing.T) {
	const id = "stream-1"
	negative := int64(-1)
	unsafe := int64(maxSafeJSONInteger) + 1
	for _, tc := range []struct {
		name, field string
		options StreamOptions
	}{
		{"negative serialization", "serializationOverheadBytes", StreamOptions{SerializationOverheadBytes: &negative}},
		{"negative gap", "interFrameGapBytes", StreamOptions{InterFrameGapBytes: &negative}},
		{"unsafe serialization", "serializationOverheadBytes", StreamOptions{SerializationOverheadBytes: &unsafe}},
		{"unsafe gap", "interFrameGapBytes", StreamOptions{InterFrameGapBytes: &unsafe}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forwarding := map[string]any{"streams": []any{
				map[string]any{"definition": map[string]any{"id": id, "trafficSpec": map[string]any{}}},
			}}
			err := applyEthernetOverhead(forwarding, map[string]StreamOptions{id: tc.options})
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("expected explicit overhead rejection for %s, got %v", tc.field, err)
			}
		})
	}
}
