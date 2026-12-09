package internalOptimizer

import (
	"fmt"
	"math"

	"OpenCNC/common/structures/devicemodelregistry"
	forwarding_plane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

// Map recognized numeric hardware limitations to eligible ordinary bridge
// ports. The rule catalog determines the output mechanism and field; the FPM
// determines actual support. No flags, limits or FPM state are fabricated.
func mapHardwareLimitsToPorts(fpm *forwarding_plane.ForwardingPlaneModel, limitsByNode map[string][]hardwareLimit, rules []hardwareLimitRule) (map[string]any, error) {
	if fpm == nil || fpm.GetTopology() == nil {
		return nil, fmt.Errorf("forwarding-plane topology is missing")
	}
	devices := make([]any, 0)
	seen := make(map[string]bool)
	for _, node := range fpm.GetTopology().GetNodes() {
		if node == nil {
			return nil, fmt.Errorf("topology contains a nil node")
		}
		nodeID := node.GetName()
		if nodeID == "" || seen[nodeID] {
			return nil, fmt.Errorf("missing or duplicate node ID %q", nodeID)
		}
		seen[nodeID] = true
		limits := limitsByNode[nodeID]
		if len(limits) == 0 || node.GetType().String() != "BRIDGE" {
			continue
		}
		values := make(map[string]map[string]any)
		for _, limit := range limits {
			var matched *hardwareLimitRule
			for i := range rules {
				rule := &rules[i]
				if rule.mechanism == limit.Mechanism && rule.field == limit.Field && rule.path == limit.TargetPath {
					matched = rule
					break
				}
			}
			if matched == nil || math.IsNaN(limit.Value) || math.IsInf(limit.Value, 0) || limit.Value < matched.minValue || limit.Value > matched.maxRaw || (matched.integral && math.Trunc(limit.Value) != limit.Value) {
				return nil, fmt.Errorf("node %q: invalid or unconfirmed %s.%s limitation path/value", nodeID, limit.Mechanism, limit.Field)
			}
			if values[limit.Mechanism] == nil {
				values[limit.Mechanism] = make(map[string]any)
			}
			fields := values[limit.Mechanism]
			if previous, exists := fields[limit.Field]; exists && previous != limit.Value {
				return nil, fmt.Errorf("node %q: conflicting %s.%s limitations", nodeID, limit.Mechanism, limit.Field)
			}
			fields[limit.Field] = limit.Value
		}
		ports := make(map[string]any)
		for _, port := range node.GetPorts() {
			if port == nil || port.GetCapabilities() == nil {
				continue
			}
			caps := port.GetCapabilities()
			// Only this boundary knows the OpenCNC mechanism-specific flags.
			supported := map[string]bool{"TAS": caps.GetSupportsTas(), "CBS": caps.GetSupportsCbs(), "FRER": caps.GetSupportsFrer()}
			mechanisms := make(map[string]any)
			for mechanism, fields := range values {
				supports, known := supported[mechanism]
				if !known {
					return nil, fmt.Errorf("node %q: no port support mapping for mechanism %q", nodeID, mechanism)
				}
				if !supports {
					continue
				}
				copied := make(map[string]any, len(fields))
				for field, value := range fields {
					copied[field] = value
				}
				mechanisms[mechanism] = copied
			}
			if len(mechanisms) == 0 {
				continue
			}
			if model := port.GetDeviceModel(); model != "" && model != node.GetDeviceInfo().GetDeviceModel() {
				return nil, fmt.Errorf("node %q port %q: separate port DeviceModel is not supported by this mapping", nodeID, port.GetId())
			}
			id := port.GetId()
			if _, exists := ports[id]; id == "" || exists {
				return nil, fmt.Errorf("node %q: missing or duplicate eligible port ID %q", nodeID, id)
			}
			ports[id] = map[string]any{"mechanisms": mechanisms}
		}
		if len(ports) > 0 {
			devices = append(devices, map[string]any{"nodeId": nodeID, "ports": ports})
		}
	}
	for nodeID := range limitsByNode {
		if !seen[nodeID] {
			return nil, fmt.Errorf("hardware limitations reference unknown node %q", nodeID)
		}
	}
	return map[string]any{"devices": devices}, nil
}

func prepareHardwareCapabilities(
	fpm *forwarding_plane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
) (map[string]any, error) {

	limitsByNode, err := collectHardwareLimitsByNode(
		deviceModels, hardwareLimitRules,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"device limitation extraction: %w", err,
		)
	}

	additional, err := mapHardwareLimitsToPorts(
		fpm, limitsByNode, hardwareLimitRules,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"device limitation port mapping: %w", err,
		)
	}

	return additional, nil
}
