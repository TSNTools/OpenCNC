package internalOptimizer

import (
	"reflect"
	"testing"

	"OpenCNC/common/structures/devicemodelregistry"
	forwarding_plane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func b1MappingTestFPM(t *testing.T) *forwarding_plane.ForwardingPlaneModel {
	t.Helper()
	const input = `{"topology":{"nodes":[
		{"name":"SW1","type":"BRIDGE","ports":[
			{"id":"P1","capabilities":{"supportsTas":true}},
			{"id":"P2","capabilities":{"supportsTas":true}},
			{"id":"P3","capabilities":{"supportsCbs":true}},
			{"id":"P4"}]},
		{"name":"SW2","type":"BRIDGE","ports":[{"id":"P1","capabilities":{"supportsTas":true}}]},
		{"name":"SW3","type":"BRIDGE","ports":[{"id":"P1","capabilities":{"supportsTas":true}}]},
		{"name":"ES1","type":"END_STATION","ports":[{"id":"P1","capabilities":{"supportsTas":true}}]}
	]}}`
	var fpm forwarding_plane.ForwardingPlaneModel
	if err := protojson.Unmarshal([]byte(input), &fpm); err != nil {
		t.Fatal(err)
	}
	return &fpm
}

func b1SyntheticGCLModel(value float64) *devicemodelregistry.DeviceModel {
	return &devicemodelregistry.DeviceModel{Limitations: []*devicemodelregistry.DeviceLimitation{{
		TargetPath: bridgeAdminGCLPath,
		Parameter: &devicemodelregistry.LimitationParameter{
			Name: "length", Unit: "entries",
			TargetKind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LIST,
		},
		Comparison: devicemodelregistry.LimitationComparison_LIMITATION_LESS_OR_EQUAL,
		Threshold:  value,
	}}}
}

func TestB1MapTASGCLLimitsToPorts(t *testing.T) {
	fpm := b1MappingTestFPM(t)
	original := proto.Clone(fpm)
	models := map[string]*devicemodelregistry.DeviceModel{
		"SW1": b1SyntheticGCLModel(64),
		"SW2": b1SyntheticGCLModel(128),
		"SW3": {},
		"ES1": b1SyntheticGCLModel(256),
	}
	limits, err := collectHardwareLimitsByNode(models, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mapHardwareLimitsToPorts(fpm, limits, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	portLimit := func(n float64) map[string]any {
		return map[string]any{"mechanisms": map[string]any{"TAS": map[string]any{"maxGclEntries": n}}}
	}
	want := map[string]any{"devices": []any{
		map[string]any{"nodeId": "SW1", "ports": map[string]any{"P1": portLimit(64), "P2": portLimit(64)}},
		map[string]any{"nodeId": "SW2", "ports": map[string]any{"P1": portLimit(128)}},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mapping mismatch: got %#v, want %#v", got, want)
	}
	if !proto.Equal(fpm, original) {
		t.Fatal("original FPM was modified")
	}
}

func TestB1MapTASGCLLimitsEmpty(t *testing.T) {
	got, err := mapHardwareLimitsToPorts(b1MappingTestFPM(t), nil, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, map[string]any{"devices": []any{}}) {
		t.Fatalf("fabricated limits: %#v", got)
	}
}

func TestB1MapTASGCLLimitsRejectsAmbiguity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits map[string][]hardwareLimit
	}{
		{"conflicting thresholds", map[string][]hardwareLimit{"SW1": {{TargetPath: bridgeAdminGCLPath, Mechanism: "TAS", Field: "maxGclEntries", Value: 64}, {TargetPath: bridgeAdminGCLPath, Mechanism: "TAS", Field: "maxGclEntries", Value: 128}}}},
		{"unconfirmed XPath", map[string][]hardwareLimit{"SW1": {{TargetPath: "/test/admin-control-list/gate-control-entry", Mechanism: "TAS", Field: "maxGclEntries", Value: 64}}}},
		{"unknown node", map[string][]hardwareLimit{"UNKNOWN": {{TargetPath: bridgeAdminGCLPath, Mechanism: "TAS", Field: "maxGclEntries", Value: 64}}}},
		{"zero threshold", map[string][]hardwareLimit{"SW1": {{TargetPath: bridgeAdminGCLPath, Mechanism: "TAS", Field: "maxGclEntries", Value: 0}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mapHardwareLimitsToPorts(b1MappingTestFPM(t), tc.limits, hardwareLimitRules); err == nil {
				t.Fatal("expected mapping error")
			}
		})
	}
}

// The model uses explicit controlled conventions, not measured hardware values.
func b1SyntheticTASModel(gcl, tickTenths, minOpen, maxCycle float64) *devicemodelregistry.DeviceModel {
	model := b1SyntheticGCLModel(gcl)
	model.Limitations = append(model.Limitations, &devicemodelregistry.DeviceLimitation{
		TargetPath: bridgeTickGranularityPath,
		Parameter: &devicemodelregistry.LimitationParameter{
			Name: "tick granularity", Unit: "0.1 ns",
			TargetKind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LEAF,
		},
		Comparison: devicemodelregistry.LimitationComparison_LIMITATION_EQUAL,
		Threshold:  tickTenths,
	})
	if minOpen > 0 {
		model.Limitations = append(model.Limitations, &devicemodelregistry.DeviceLimitation{
			TargetPath: bridgeAdminGCLPath,
			Parameter: &devicemodelregistry.LimitationParameter{
				Name: "min gate open time", Unit: "ns",
				TargetKind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LIST,
			},
			Comparison: devicemodelregistry.LimitationComparison_LIMITATION_GREATER_OR_EQUAL,
			Threshold:  minOpen,
		})
	}
	if maxCycle > 0 {
		model.Limitations = append(model.Limitations, &devicemodelregistry.DeviceLimitation{
			TargetPath: bridgeAdminCycleTimePath,
			Parameter: &devicemodelregistry.LimitationParameter{
				Name: "max cycle time", Unit: "ns",
				TargetKind: devicemodelregistry.TargetKind_YANG_NODE_KIND_CONTAINER,
			},
			Comparison: devicemodelregistry.LimitationComparison_LIMITATION_LESS_OR_EQUAL,
			Threshold:  maxCycle,
		})
	}
	return model
}

func TestB1MapAllTASLimits(t *testing.T) {
	fpm := b1MappingTestFPM(t)
	original := proto.Clone(fpm)
	limits, err := collectHardwareLimitsByNode(map[string]*devicemodelregistry.DeviceModel{
		"SW1": b1SyntheticTASModel(256, 3200, 0, 1_000_000_000),
		"SW2": b1SyntheticTASModel(512, 80, 700, 1_000_000_000),
		"SW3": {},
	}, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mapHardwareLimitsToPorts(fpm, limits, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	port := func(fields map[string]any) map[string]any {
		return map[string]any{"mechanisms": map[string]any{"TAS": fields}}
	}
	br := port(map[string]any{"maxGclEntries": float64(256), "gateTimeGranularityNs": float64(320), "maxCycleTimeNs": float64(1_000_000_000)})
	rely := port(map[string]any{"maxGclEntries": float64(512), "gateTimeGranularityNs": float64(8), "minGateOpenTimeNs": float64(700), "maxCycleTimeNs": float64(1_000_000_000)})
	want := map[string]any{"devices": []any{
		map[string]any{"nodeId": "SW1", "ports": map[string]any{"P1": br, "P2": br}},
		map[string]any{"nodeId": "SW2", "ports": map[string]any{"P1": rely}},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mapping mismatch: got %#v, want %#v", got, want)
	}
	if !proto.Equal(fpm, original) {
		t.Fatal("original FPM modified")
	}
}

func TestB1MapAdditionalTASLimitsInvalid(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*devicemodelregistry.DeviceModel)
	}{
		{"fractional nanoseconds", func(m *devicemodelregistry.DeviceModel) { m.Limitations[1].Threshold = 85 }},
		{"wrong tick unit", func(m *devicemodelregistry.DeviceModel) { m.Limitations[1].Parameter.Unit = "us" }},
		{"wrong comparison", func(m *devicemodelregistry.DeviceModel) {
			m.Limitations[2].Comparison = devicemodelregistry.LimitationComparison_LIMITATION_LESS_OR_EQUAL
		}},
		{"negative open time", func(m *devicemodelregistry.DeviceModel) { m.Limitations[2].Threshold = -1 }},
		{"zero cycle time", func(m *devicemodelregistry.DeviceModel) { m.Limitations[3].Threshold = 0 }},
		{"fractional cycle time", func(m *devicemodelregistry.DeviceModel) { m.Limitations[3].Threshold = 1.5 }},
		{"wrong cycle unit", func(m *devicemodelregistry.DeviceModel) { m.Limitations[3].Parameter.Unit = "ms" }},
		{"wrong cycle comparison", func(m *devicemodelregistry.DeviceModel) {
			m.Limitations[3].Comparison = devicemodelregistry.LimitationComparison_LIMITATION_GREATER_OR_EQUAL
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := b1SyntheticTASModel(512, 80, 700, 1_000_000_000)
			tc.mutate(m)
			if _, err := extractHardwareLimits(m, hardwareLimitRules); err == nil {
				t.Fatal("expected extraction error")
			}
		})
	}
}

func TestB1MapMissingMaxCycleTime(t *testing.T) {
	limits, err := collectHardwareLimitsByNode(map[string]*devicemodelregistry.DeviceModel{
		"SW1": b1SyntheticTASModel(256, 3200, 0, 0),
	}, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mapHardwareLimitsToPorts(b1MappingTestFPM(t), limits, hardwareLimitRules)
	if err != nil {
		t.Fatal(err)
	}
	dev := got["devices"].([]any)[0].(map[string]any)
	tas := dev["ports"].(map[string]any)["P1"].(map[string]any)["mechanisms"].(map[string]any)["TAS"].(map[string]any)
	if _, ok := tas["maxCycleTimeNs"]; ok {
		t.Fatal("unregistered cycle limit must not be invented")
	}
}

// A synthetic CBS rule demonstrates extension without changing the pipeline.
// The XPath/value are test-only and are not registered hardware conventions.
func TestB1MapMixedMechanisms(t *testing.T) {
	const testPath = bridgePortPath + "/test-cbs-limit"
	rules := append([]hardwareLimitRule(nil), hardwareLimitRules...)
	rules = append(rules, hardwareLimitRule{mechanism: "CBS", field: "idleSlopeGranularityBps", path: testPath, names: []string{"test granularity"}, kind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LEAF, comparison: devicemodelregistry.LimitationComparison_LIMITATION_EQUAL, units: map[string]float64{"bps": 1}, minValue: 0.001, maxRaw: 1e9})
	model := b1SyntheticGCLModel(64)
	model.Limitations = append(model.Limitations, &devicemodelregistry.DeviceLimitation{TargetPath: testPath, Parameter: &devicemodelregistry.LimitationParameter{Name: "test granularity", Unit: "bps", TargetKind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LEAF}, Comparison: devicemodelregistry.LimitationComparison_LIMITATION_EQUAL, Threshold: 2.5})
	fpm := b1MappingTestFPM(t)
	// P2 supports both mechanisms; P1 is TAS-only and P3 is CBS-only.
	fpm.GetTopology().GetNodes()[0].GetPorts()[1].GetCapabilities().SupportsCbs = true
	original := proto.Clone(fpm)
	limits, err := collectHardwareLimitsByNode(map[string]*devicemodelregistry.DeviceModel{"SW1": model}, rules)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mapHardwareLimitsToPorts(fpm, limits, rules)
	if err != nil {
		t.Fatal(err)
	}
	tas := map[string]any{"maxGclEntries": float64(64)}
	cbs := map[string]any{"idleSlopeGranularityBps": 2.5}
	want := map[string]any{"devices": []any{map[string]any{"nodeId": "SW1", "ports": map[string]any{
		"P1": map[string]any{"mechanisms": map[string]any{"TAS": tas}},
		"P2": map[string]any{"mechanisms": map[string]any{"TAS": tas, "CBS": cbs}},
		"P3": map[string]any{"mechanisms": map[string]any{"CBS": cbs}},
	}}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed mechanism mapping: got %#v, want %#v", got, want)
	}
	if !proto.Equal(fpm, original) {
		t.Fatal("original FPM modified")
	}
	// The test-only rule must not leak into production extraction.
	prod, err := extractHardwareLimits(model, hardwareLimitRules)
	if err != nil || len(prod) != 1 || prod[0].Mechanism != "TAS" {
		t.Fatalf("unexpected production limits: %#v, %v", prod, err)
	}
}
