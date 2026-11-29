package internalOptimizer

import (
	"fmt"
	"math"
	"strings"

	"OpenCNC/common/structures/devicemodelregistry"
)

// A normalized numeric hardware limitation. Mechanism and field are supplied
// by the rule catalog, not inferred from device names or requested mechanisms.
type hardwareLimit struct {
	TargetPath string
	Mechanism  string
	Field      string
	Value      float64
}

type hardwareLimitRule struct {
	mechanism  string
	field      string
	path       string
	names      []string
	kind       devicemodelregistry.TargetKind
	comparison devicemodelregistry.LimitationComparison
	units      map[string]float64 // divisor from source units to contract units
	integral   bool
	minValue   float64
	maxRaw     float64
}

const bridgePortPath = "/interfaces/interface/bridge-port"
const bridgeAdminGCLPath = bridgePortPath + "/gate-parameter-table/admin-control-list/gate-control-entry"
const bridgeAdminCycleTimePath = bridgePortPath + "/gate-parameter-table/admin-cycle-time"
const bridgeTickGranularityPath = bridgePortPath + "/gate-parameter-table/tick-granularity"
const maxUint32Limit = float64(^uint32(0))

// Only evidenced/proposed TAS input conventions are enabled initially.
// Add numeric CBS/other rules here once their source semantics are confirmed.
// Exact registry XPath, minimum open-window and scalar cycle-time conventions
// remain controlled-test conventions, not verified physical hardware metadata.
var hardwareLimitRules = []hardwareLimitRule{
	{mechanism: "TAS", field: "maxGclEntries", path: bridgeAdminGCLPath, names: []string{"length", "max gcl entries"}, kind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LIST, comparison: devicemodelregistry.LimitationComparison_LIMITATION_LESS_OR_EQUAL, units: map[string]float64{"entries": 1, "": 1}, integral: true, minValue: 1, maxRaw: maxUint32Limit},
	{mechanism: "TAS", field: "gateTimeGranularityNs", path: bridgeTickGranularityPath, names: []string{"tick granularity"}, kind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LEAF, comparison: devicemodelregistry.LimitationComparison_LIMITATION_EQUAL, units: map[string]float64{"0.1 ns": 10, "ns": 1}, integral: true, minValue: 1, maxRaw: maxUint32Limit},
	// Rational admin-cycle-time represented as a scalar nanosecond bound.
	{mechanism: "TAS", field: "maxCycleTimeNs", path: bridgeAdminCycleTimePath, names: []string{"max cycle time"}, kind: devicemodelregistry.TargetKind_YANG_NODE_KIND_CONTAINER, comparison: devicemodelregistry.LimitationComparison_LIMITATION_LESS_OR_EQUAL, units: map[string]float64{"ns": 1}, integral: true, minValue: 1, maxRaw: maxUint32Limit},
	// Minimum open window, not the duration of every individual GCL entry.
	{mechanism: "TAS", field: "minGateOpenTimeNs", path: bridgeAdminGCLPath, names: []string{"min gate open time"}, kind: devicemodelregistry.TargetKind_YANG_NODE_KIND_LIST, comparison: devicemodelregistry.LimitationComparison_LIMITATION_GREATER_OR_EQUAL, units: map[string]float64{"ns": 1}, integral: true, minValue: 1, maxRaw: maxUint32Limit},
}

func extractHardwareLimits(model *devicemodelregistry.DeviceModel, rules []hardwareLimitRule) ([]hardwareLimit, error) {
	if model == nil {
		return nil, fmt.Errorf("DeviceModel is nil")
	}
	var result []hardwareLimit
	for _, limit := range model.GetLimitations() {
		if limit == nil || limit.GetParameter() == nil {
			continue
		}
		p := limit.GetParameter()
		path := limit.GetTargetPath()
		name := strings.ToLower(strings.TrimSpace(p.GetName()))
		for _, rule := range rules {
			// Candidate recognition; the mapper checks the exact bridge-port path.
			if !strings.HasSuffix(path, strings.TrimPrefix(rule.path, bridgePortPath)) {
				continue
			}
			matched := false
			for _, candidate := range rule.names {
				if name == candidate {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
			if p.GetTargetKind() != rule.kind || limit.GetComparison() != rule.comparison {
				return nil, fmt.Errorf("%s.%s: unexpected target kind or comparison", rule.mechanism, rule.field)
			}
			divisor, ok := rule.units[p.GetUnit()]
			if !ok || divisor <= 0 {
				return nil, fmt.Errorf("%s.%s: unexpected unit %q", rule.mechanism, rule.field, p.GetUnit())
			}
			raw := limit.GetThreshold()
			value := raw / divisor
			if math.IsNaN(raw) || math.IsInf(raw, 0) || raw > rule.maxRaw || value < rule.minValue ||
				(rule.integral && (math.Trunc(raw) != raw || math.Trunc(value) != value)) {
				return nil, fmt.Errorf("%s.%s: invalid or non-representable threshold %v", rule.mechanism, rule.field, raw)
			}
			result = append(result, hardwareLimit{TargetPath: path, Mechanism: rule.mechanism, Field: rule.field, Value: value})
			break
		}
	}
	return result, nil
}

func collectHardwareLimitsByNode(models map[string]*devicemodelregistry.DeviceModel, rules []hardwareLimitRule) (map[string][]hardwareLimit, error) {
	result := make(map[string][]hardwareLimit)
	for nodeID, model := range models {
		limits, err := extractHardwareLimits(model, rules)
		if err != nil {
			return nil, fmt.Errorf("node %q: %w", nodeID, err)
		}
		if len(limits) > 0 {
			result[nodeID] = limits
		}
	}
	return result, nil
}
