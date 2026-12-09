package internalOptimizer

import (
	"OpenCNC/common/structures/qbv"
	"bytes"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"OpenCNC/common/structures/qav"
	"OpenCNC/common/structures/topology_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

type responseNodeDelta struct {
	NodeID      string              `json:"nodeId"`
	PortConfigs []responsePortDelta `json:"portConfigs"`
}
type responsePortDelta struct {
	PortID       string               `json:"portId"`
	QueueConfigs []responseQueueDelta `json:"queueConfigs"`
	GCL          json.RawMessage      `json:"gcl"`
}
type responseQueueDelta struct {
	QueueID    uint32                   `json:"queueId"`
	Scheduling *string                  `json:"scheduling"`
	CBS        []responseCBSRecordDelta `json:"cbs"`
}
type responseCBSRecordDelta struct {
	EgressQueueID     uint32  `json:"egressQueueId"`
	AdminState        *string `json:"adminState"`
	AdminIdleSlopeBps *uint64 `json:"adminIdleSlopeBps"`
	SendSlopeBps      *uint64 `json:"sendSlopeBps"`
	HiCreditBytes     *uint64 `json:"hiCreditBytes"`
	LoCreditBytes     *uint64 `json:"loCreditBytes"`
	Description       *string `json:"description"`
}

func prepareTopologyConfiguration(
	model *forwardingplane.ForwardingPlaneModel,
	raw json.RawMessage,
) (*topology_config.TopologyConfig, error) {

	nodes, err := decodeConfigurationChanges(raw)
	if err != nil {
		return nil, err
	}

	if len(nodes) == 0 {
		return nil, nil
	}

	if model.Configuration == nil {
		return nil, fmt.Errorf("native topology configuration is missing; there is no saved network configuration to update")
	}

	physicalPorts, err := buildPhysicalPortIndex(model)
	if err != nil {
		return nil, err
	}

	config := proto.Clone(model.Configuration).(*topology_config.TopologyConfig)

	if err := applyNodeChanges(config, nodes, physicalPorts); err != nil {
		return nil, err
	}

	return config, nil
}

func applyConfigurationChanges(
	model *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) error {

	raw, exists := changes["configuration"]
	if !exists {
		return nil
	}

	config, err := prepareTopologyConfiguration(model, raw)
	if err != nil {
		return err
	}

	if config != nil {
		model.Configuration = config
	}

	return nil
}

func decodeConfigurationChanges(
	raw json.RawMessage,
) ([]responseNodeDelta, error) {

	var configuration struct {
		NodeConfigs []responseNodeDelta `json:"nodeConfigs"`
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&configuration); err != nil {
		return nil, fmt.Errorf(
			"unsupported configuration changes; CNC could not decode the requested node, port or queue settings: %w", err,
		)
	}

	return configuration.NodeConfigs, nil
}

func buildPhysicalPortIndex(clone *forwardingplane.ForwardingPlaneModel) (map[string]map[string]int32, error) {
	physicalPorts := make(map[string]map[string]int32)
	for nodeIndex, node := range clone.GetTopology().GetNodes() {
		if node == nil || node.GetName() == "" {
			return nil, fmt.Errorf("invalid physical topology node at topology.nodes[%d]: node is nil or has an empty name", nodeIndex)
		}
		if _, duplicate := physicalPorts[node.GetName()]; duplicate {
			return nil, fmt.Errorf("duplicate physical topology node %q; node names must be unique in the original model", node.GetName())
		}
		ports := make(map[string]int32)
		for portIndex, port := range node.GetPorts() {
			if port == nil || port.GetId() == "" {
				return nil, fmt.Errorf("invalid physical topology port on %s at ports[%d]: port is nil or has an empty ID", node.GetName(), portIndex)
			}
			if _, duplicate := ports[port.GetId()]; duplicate {
				return nil, fmt.Errorf("duplicate physical topology port %s/%s; port IDs must be unique within a node", node.GetName(), port.GetId())
			}
			ports[port.GetId()] = port.GetNumberOfQueues()
		}
		physicalPorts[node.GetName()] = ports
	}
	return physicalPorts, nil
}

func applyNodeChanges(configuration *topology_config.TopologyConfig, nodes []responseNodeDelta, physicalPorts map[string]map[string]int32) error {
	seenNodes := make(map[string]bool)
	for _, nodeDelta := range nodes {
		if seenNodes[nodeDelta.NodeID] {
			return fmt.Errorf("duplicate configuration update node %s; the response contains more than one update for this node", nodeDelta.NodeID)
		}
		seenNodes[nodeDelta.NodeID] = true
		portCounts, knownNode := physicalPorts[nodeDelta.NodeID]
		if !knownNode {
			return fmt.Errorf("configuration update references unknown physical node %s: no node with this ID exists in the preserved topology", nodeDelta.NodeID)
		}
		node, err := findOrAppendNodeConfig(configuration, nodeDelta.NodeID)
		if err != nil {
			return fmt.Errorf("cannot locate or create native configuration for node %q: %w", nodeDelta.NodeID, err)
		}
		if len(nodeDelta.PortConfigs) == 0 {
			return fmt.Errorf("configuration update node %s has no port updates; provide at least one port configuration", nodeDelta.NodeID)
		}
		if err := applyPortChanges(node, nodeDelta, portCounts); err != nil {
			return err
		}
	}
	return nil
}

func applyPortChanges(node *topology_config.NodeConfig, nodeDelta responseNodeDelta, portCounts map[string]int32) error {
	seenPorts := make(map[string]bool)
	for _, portDelta := range nodeDelta.PortConfigs {
		if seenPorts[portDelta.PortID] {
			return fmt.Errorf("duplicate configuration update port %s/%s; the response contains more than one update for this port", nodeDelta.NodeID, portDelta.PortID)
		}
		seenPorts[portDelta.PortID] = true
		queueCount, knownPort := portCounts[portDelta.PortID]
		if !knownPort {
			return fmt.Errorf("configuration update references unknown physical port %s/%s: this port does not exist on the specified node in the preserved topology", nodeDelta.NodeID, portDelta.PortID)
		}
		port, err := findOrAppendPortConfig(node, portDelta.PortID)
		if err != nil {
			return fmt.Errorf("cannot locate or create native configuration for node %q, port %q: %w", nodeDelta.NodeID, portDelta.PortID, err)
		}
		if len(portDelta.QueueConfigs) == 0 && len(portDelta.GCL) == 0 {
			return fmt.Errorf(
				"configuration update port %s/%s has no supported updates; expected queueConfigs or gcl",
				nodeDelta.NodeID, portDelta.PortID,
			)
		}

		if len(portDelta.GCL) > 0 {
			gcl, err := mergeResponseGCL(port.Gcl, portDelta.GCL)
			if err != nil {
				return fmt.Errorf("could not apply the gate control list (GCL) on node %q, port %q: %w", nodeDelta.NodeID, portDelta.PortID, err)
			}

			port.Gcl = gcl
		}
		if err := applyQueueChanges(port, nodeDelta.NodeID, portDelta, queueCount); err != nil {
			return err
		}
	}
	return nil
}

func applyQueueChanges(port *topology_config.PortConfig, nodeID string, portDelta responsePortDelta, queueCount int32) error {
	seenQueues := make(map[uint32]bool)
	for _, queueDelta := range portDelta.QueueConfigs {
		if seenQueues[queueDelta.QueueID] {
			return fmt.Errorf("duplicate queue update %s/%s/%d; the response configures this queue more than once", nodeID, portDelta.PortID, queueDelta.QueueID)
		}
		seenQueues[queueDelta.QueueID] = true
		if queueCount <= 0 || uint64(queueDelta.QueueID) >= uint64(queueCount) {
			if queueCount <= 0 {
				return fmt.Errorf("queue %s/%s/%d is outside the %d physical queues: node %q, port %q has no valid physical queue count (%d); a positive queue count is required", nodeID, portDelta.PortID, queueDelta.QueueID, queueCount, nodeID, portDelta.PortID, queueCount)
			}
			return fmt.Errorf("queue %d on node %q, port %q is outside the %d physical queues; valid queue IDs are 0 to %d", queueDelta.QueueID, nodeID, portDelta.PortID, queueCount, queueCount-1)
		}
		if len(queueDelta.CBS) == 0 {
			return fmt.Errorf("queue update %s/%s/%d has no CBS records; this adapter requires CBS parameters for queue updates", nodeID, portDelta.PortID, queueDelta.QueueID)
		}
		queue, newlyAdded, err := findOrAppendQueueConfig(port, queueDelta.QueueID)
		if err != nil {
			return fmt.Errorf("cannot locate or create native configuration for node %q, port %q, queue %d: %w", nodeID, portDelta.PortID, queueDelta.QueueID, err)
		}
		if queueDelta.Scheduling != nil {
			if *queueDelta.Scheduling != "CREDIT_BASED_SHAPER" {
				return fmt.Errorf("unsupported non-CBS scheduling change for %s/%s/%d: received %q; expected CREDIT_BASED_SHAPER", nodeID, portDelta.PortID, queueDelta.QueueID, *queueDelta.Scheduling)
			}
			queue.Scheduling = topology_config.SchedulingModel_CREDIT_BASED_SHAPER.Enum()
		} else if newlyAdded || queue.GetScheduling() != topology_config.SchedulingModel_CREDIT_BASED_SHAPER {
			return fmt.Errorf("queue %s/%s/%d must explicitly select CREDIT_BASED_SHAPER: scheduling was omitted and this is a new queue or its existing scheduling is not CBS", nodeID, portDelta.PortID, queueDelta.QueueID)
		}
		if err := applyCBSChanges(queue, nodeID, portDelta.PortID, queueDelta); err != nil {
			return err
		}
	}
	return nil
}

func applyCBSChanges(queue *topology_config.QueueConfig, nodeID, portID string, queueDelta responseQueueDelta) error {
	seenCBS := make(map[uint32]bool)
	for _, delta := range queueDelta.CBS {
		if seenCBS[delta.EgressQueueID] {
			return fmt.Errorf("duplicate CBS record for %s/%s/%d; only one CBS record per egress queue is supported", nodeID, portID, queueDelta.QueueID)
		}
		seenCBS[delta.EgressQueueID] = true
		if delta.EgressQueueID != queueDelta.QueueID {
			return fmt.Errorf("CBS egressQueueId does not match parent queueId for %s/%s/%d: received %d; expected %d", nodeID, portID, queueDelta.QueueID, delta.EgressQueueID, queueDelta.QueueID)
		}
		cbs, isNew, err := findOrAppendCBSConfig(queue, delta.EgressQueueID)
		if err != nil {
			return fmt.Errorf("cannot locate or create CBS record for node %q, port %q, queue %d: %w", nodeID, portID, delta.EgressQueueID, err)
		}
		if isNew && (delta.AdminState == nil || delta.AdminIdleSlopeBps == nil ||
			delta.SendSlopeBps == nil || delta.HiCreditBytes == nil || delta.LoCreditBytes == nil) {
			missing := []string{}
			if delta.AdminState == nil {
				missing = append(missing, "adminState")
			}
			if delta.AdminIdleSlopeBps == nil {
				missing = append(missing, "adminIdleSlopeBps")
			}
			if delta.SendSlopeBps == nil {
				missing = append(missing, "sendSlopeBps")
			}
			if delta.HiCreditBytes == nil {
				missing = append(missing, "hiCreditBytes")
			}
			if delta.LoCreditBytes == nil {
				missing = append(missing, "loCreditBytes")
			}
			return fmt.Errorf("new CBS record %s/%s/%d requires complete parameters: missing fields %v", nodeID, portID, queueDelta.QueueID, missing)
		}
		if delta.AdminState != nil {
			switch *delta.AdminState {
			case "ENABLED":
				cbs.AdminState = qav.AdminState_ENABLED
			case "DISABLED":
				cbs.AdminState = qav.AdminState_DISABLED
			default:
				return fmt.Errorf("invalid CBS adminState for %s/%s/%d: received %q; expected ENABLED or DISABLED", nodeID, portID, queueDelta.QueueID, *delta.AdminState)
			}
		}
		if delta.AdminIdleSlopeBps != nil {
			cbs.AdminIdleSlopeBps = *delta.AdminIdleSlopeBps
		}
		if delta.SendSlopeBps != nil {
			cbs.SendSlopeBps = *delta.SendSlopeBps
		}
		if delta.HiCreditBytes != nil {
			cbs.HiCreditBytes = *delta.HiCreditBytes
		}
		if delta.LoCreditBytes != nil {
			cbs.LoCreditBytes = *delta.LoCreditBytes
		}
		if delta.Description != nil {
			cbs.Description = *delta.Description
		}
	}
	return nil
}

func findOrAppendNodeConfig(config *topology_config.TopologyConfig, nodeID string) (*topology_config.NodeConfig, error) {
	var found *topology_config.NodeConfig
	for _, item := range config.GetNodeConfigs() {
		if item == nil {
			return nil, fmt.Errorf("nil original node configuration; the saved topology contains an empty node configuration entry")
		}
		if item.GetNodeId() == nodeID {
			if found != nil {
				return nil, fmt.Errorf("duplicate original node configuration %s", nodeID)
			}
			found = item
		}
	}
	if found == nil {
		found = &topology_config.NodeConfig{NodeId: nodeID}
		config.NodeConfigs = append(config.NodeConfigs, found)
	}
	return found, nil
}

func findOrAppendPortConfig(node *topology_config.NodeConfig, portID string) (*topology_config.PortConfig, error) {
	var found *topology_config.PortConfig
	for _, item := range node.GetPortConfigs() {
		if item == nil {
			return nil, fmt.Errorf("nil original port configuration; the saved node contains an empty port configuration entry")
		}
		if item.GetPortId() == portID {
			if found != nil {
				return nil, fmt.Errorf("duplicate original port configuration %s", portID)
			}
			found = item
		}
	}
	if found == nil {
		found = &topology_config.PortConfig{PortId: portID}
		node.PortConfigs = append(node.PortConfigs, found)
	}
	return found, nil
}

func findOrAppendQueueConfig(port *topology_config.PortConfig, queueID uint32) (*topology_config.QueueConfig, bool, error) {
	var found *topology_config.QueueConfig
	for _, item := range port.GetQueueConfigs() {
		if item == nil {
			return nil, false, fmt.Errorf("nil original queue configuration; the saved port contains an empty queue configuration entry")
		}
		if item.GetQueueId() == queueID {
			if found != nil {
				return nil, false, fmt.Errorf("duplicate original queue configuration %d", queueID)
			}
			found = item
		}
	}
	if found != nil {
		return found, false, nil
	}
	found = &topology_config.QueueConfig{QueueId: queueID}
	port.QueueConfigs = append(port.QueueConfigs, found)
	return found, true, nil
}

func findOrAppendCBSConfig(queue *topology_config.QueueConfig, queueID uint32) (*qav.CbsQueueConfig, bool, error) {
	var found *qav.CbsQueueConfig
	for _, item := range queue.GetCbs() {
		if item == nil {
			return nil, false, fmt.Errorf("nil original CBS configuration; the saved queue contains an empty CBS record")
		}
		if item.GetEgressQueueId() == queueID {
			if found != nil {
				return nil, false, fmt.Errorf("duplicate original CBS configuration %d", queueID)
			}
			found = item
		}
	}
	if found != nil {
		return found, false, nil
	}
	found = &qav.CbsQueueConfig{EgressQueueId: queueID}
	queue.Cbs = append(queue.Cbs, found)
	return found, true, nil
}

// JSON decoding and native safety checks
func decodeResponseGCL(raw json.RawMessage) (*qbv.GateControlList, error) {
	var data map[string]json.RawMessage

	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("could not read the returned GCL as JSON: %w", err)
	}

	var entries []map[string]json.RawMessage

	if err := json.Unmarshal(data["entries"], &entries); err != nil {
		return nil, fmt.Errorf("could not read GCL entries; expected an array of gate control entries: %w", err)
	}

	// These OaaS annotations have no corresponding CNC fields.
	for _, entry := range entries {
		delete(entry, "startTimeNs")
		delete(entry, "streamIds")
		delete(entry, "openTrafficClasses")
	}

	encoded, err := json.Marshal(entries)
	if err != nil {
		return nil, fmt.Errorf("could not encode GCL entries for the native model: %w", err)
	}

	data["entries"] = encoded

	nativeJSON, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("could not encode the GCL for the native model: %w", err)
	}

	var gcl qbv.GateControlList

	if err := protojson.Unmarshal(nativeJSON, &gcl); err != nil {
		return nil, fmt.Errorf("returned GCL cannot be represented in the native CNC gate control list: %w", err)
	}

	if gcl.GetCycleTime() == 0 || len(gcl.GetEntries()) == 0 {
		return nil, fmt.Errorf("incomplete GCL schedule: cycle time is %d and there are %d entries; expected a positive cycle time and at least one entry", gcl.GetCycleTime(), len(gcl.GetEntries()))
	}
	// A native CNC GCL entry requires a gate-state bitmap.
	// Do not infer gate states from OaaS annotations.
	for _, entry := range gcl.GetEntries() {
		if len(entry.GetGateStates()) == 0 {
			return nil, fmt.Errorf(
				"GCL entry %d has no gate-state bitmap; CNC requires explicit gate states to configure this entry",
				entry.GetIndex(),
			)
		}
	}

	return &gcl, nil
}

// mergeResponseGCL replaces the schedule while preserving omitted
// optional metadata on the cloned forwarding-plane model.
func mergeResponseGCL(
	existing *qbv.GateControlList,
	raw json.RawMessage,
) (*qbv.GateControlList, error) {
	updated, err := decodeResponseGCL(raw)
	if err != nil {
		return nil, err
	}

	// Initial configuration: no existing GCL to preserve.
	if existing == nil {
		return updated, nil
	}

	// Identify explicitly provided fields, including zero values.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("could not identify the supplied GCL metadata fields: %w", err)
	}

	// Replace the schedule atomically.
	existing.CycleTime = updated.CycleTime
	existing.Entries = updated.Entries

	// Update optional metadata only when explicitly provided.
	if _, ok := fields["scheduleId"]; ok {
		existing.ScheduleId = updated.ScheduleId
	}

	if _, ok := fields["baseTime"]; ok {
		existing.BaseTime = updated.BaseTime
	}

	if _, ok := fields["baseTimeRef"]; ok {
		existing.BaseTimeRef = updated.BaseTimeRef
	}

	if _, ok := fields["adminState"]; ok {
		existing.AdminState = updated.AdminState
	}

	if _, ok := fields["description"]; ok {
		existing.Description = updated.Description
	}

	if _, ok := fields["interfaceTimeOffsetNs"]; ok {
		existing.InterfaceTimeOffsetNs =
			updated.InterfaceTimeOffsetNs
	}

	return existing, nil
}
