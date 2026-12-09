// Applies validated optimizer configuration changes to a
// copy of the preserved native forwarding-plane model.
package internalOptimizer

import (
	"OpenCNC/common/structures/qbv"
	"bytes"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"

	"OpenCNC/common/structures/qav"
	"OpenCNC/common/structures/stream"
	streamconfig "OpenCNC/common/structures/stream_config"
	"OpenCNC/common/structures/topology_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/proto"
)

// applyValidatedOptimizerResponse applies validated changes to a clone of the
// original forwarding-plane model. Shared contract validation happens upstream.
func applyValidatedOptimizerResponse(
	validated *validatedOptimizationResult,
) (*forwardingplane.ForwardingPlaneModel, error) {
	if err := checkResponseApplicationInput(validated); err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while checking the application inputs: %w", err)
	}
	rawChanges, err := decodeSuccessfulResponse(validated.OptimizerResult)
	if err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while decoding the optimizer result: %w", err)
	}
	clone, err := cloneForwardingPlane(validated.OriginalFPM)
	if err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while copying the original forwarding-plane model: %w", err)
	}
	changes, err := decodeApplicableChanges(rawChanges, validated.Validation.Applicable)
	if err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while checking the requested changes: %w", err)
	}
	if len(changes) == 0 {
		return clone, nil // Validated no-op.
	}
	if err := applyStreamChanges(clone, changes); err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while applying stream changes: %w", err)
	}
	if err := applyConfigurationChanges(clone, changes); err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while applying topology configuration changes: %w", err)
	}
	if err := ensureModelChanged(clone, validated.Original); err != nil {
		return nil, fmt.Errorf("Response application failed (no updated model returned) while checking the updated forwarding-plane model: %w", err)
	}
	return clone, nil
}

func checkResponseApplicationInput(validated *validatedOptimizationResult) error {
	if validated == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: no validated result was supplied")
	}
	if validated.OriginalFPM == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: the original forwarding-plane model is missing")
	}
	if validated.Validation == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: the validation report is missing")
	}
	if validated.OriginalFPM.GetTopology() == nil {
		return fmt.Errorf("response application requires preserved topology: the original forwarding-plane model has no topology")
	}
	return nil
}

func decodeSuccessfulResponse(raw json.RawMessage) (json.RawMessage, error) {
	// Read the generic result envelope without imposing an algorithm-specific
	// response type. Reject changes outside the supported Phase 1 paths below.
	var result struct {
		Status   string `json:"status"`
		Solution struct {
			Changes json.RawMessage `json:"changes"`
		} `json:"solution"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, fmt.Errorf("decode validated optimizer response: %w", err)
	}
	if result.Status != "success" {
		return nil, fmt.Errorf("cannot apply unsuccessful optimizer result: status is %q; expected \"success\"", result.Status)
	}
	return result.Solution.Changes, nil
}

func cloneForwardingPlane(original *forwardingplane.ForwardingPlaneModel) (*forwardingplane.ForwardingPlaneModel, error) {
	clone, ok := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	if !ok || clone == nil {
		return nil, fmt.Errorf("clone original forwarding-plane model failed")
	}
	return clone, nil
}

func decodeApplicableChanges(raw json.RawMessage, applicable bool) (map[string]json.RawMessage, error) {
	var changes map[string]json.RawMessage
	if len(raw) == 0 ||
		bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, fmt.Errorf("optimizer response has no changes object: solution.changes is missing or null")
	}
	if err := json.Unmarshal(raw, &changes); err != nil || changes == nil {
		return nil, fmt.Errorf("invalid optimizer changes object: solution.changes must be a JSON object (decoder detail: %v)", err)
	}
	if len(changes) == 0 {
		if applicable {
			return nil, fmt.Errorf("response marked applicable but contains no changes: Applicable is true, but solution.changes is empty")
		}
		return changes, nil // Validated no-op.
	}
	if !applicable {
		return nil, fmt.Errorf("nonempty optimizer changes were marked inapplicable: Applicable is false, but solution.changes contains updates")
	}

	for path := range changes {
		if path != "configuration" && path != "streams" && path != "streamAdditions" {
			return nil, fmt.Errorf("unsupported response change path %q: this adapter supports only configuration, streams and streamAdditions", path)
		}
	}
	return changes, nil
}

func applyStreamChanges(clone *forwardingplane.ForwardingPlaneModel, changes map[string]json.RawMessage) error {
	// Apply validated stream configuration changes.
	// Reject unsupported fields to prevent silent data loss.
	if additionJSON, hasAdditions := changes["streamAdditions"]; hasAdditions {
		if err := applyStagedStreamAdditions(clone, additionJSON); err != nil {
			return fmt.Errorf("apply staged stream additions: %w", err)
		}
	}
	if routeJSON, hasRoutes := changes["streams"]; hasRoutes {
		if err := applyStreamConfigurationUpdates(clone, routeJSON); err != nil {
			return fmt.Errorf("apply generated stream paths: %w", err)
		}
	}
	return nil
}

func applyConfigurationChanges(clone *forwardingplane.ForwardingPlaneModel, changes map[string]json.RawMessage) error {
	configJSON, hasConfiguration := changes["configuration"]
	if !hasConfiguration {
		return nil // Stream-only response; final equality check is done by the caller.
	}
	if bytes.Equal(bytes.TrimSpace(configJSON), []byte("null")) {
		return fmt.Errorf("configuration change must be an object: solution.changes.configuration is null")
	}

	// DisallowUnknownFields applies recursively to nested node/port/queue/CBS
	// changes. This prevents silently discarding a valid schema field that
	// the Phase 1 native adapter cannot yet project into OpenCNC.
	var configuration struct {
		NodeConfigs []responseNodeDelta `json:"nodeConfigs"`
	}
	decoder := json.NewDecoder(bytes.NewReader(configJSON))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&configuration); err != nil {
		return fmt.Errorf("unsupported or invalid configuration change: %w", err)
	}
	if len(configuration.NodeConfigs) == 0 {
		_, hasRoutes := changes["streams"]
		_, hasAdditions := changes["streamAdditions"]
		if !hasRoutes && !hasAdditions {
			return fmt.Errorf("applicable response contains no node updates or stream paths: nodeConfigs is empty and neither streams nor streamAdditions is present")
		}
		return nil // Empty topology update with validated stream changes.
	}
	// Stream-only updates do not require topology configuration.
	// Native port updates require preserved topology configuration.
	if clone.Configuration == nil {
		return fmt.Errorf("CBS queue updates require preserved topology configuration: the original model has no configuration object for the requested node/port updates")
	}
	physicalPorts, err := buildPhysicalPortIndex(clone)
	if err != nil {
		return fmt.Errorf("cannot index the preserved physical topology: %w", err)
	}
	return applyNodeChanges(clone.Configuration, configuration.NodeConfigs, physicalPorts)
}

func buildPhysicalPortIndex(clone *forwardingplane.ForwardingPlaneModel) (map[string]map[string]int32, error) {
	physicalPorts := make(map[string]map[string]int32)
	for nodeIndex, node := range clone.GetTopology().GetNodes() {
		if node == nil || node.GetName() == "" {
			return nil, fmt.Errorf("invalid physical topology node at topology.nodes[%d]: node is nil or has an empty name", nodeIndex)
		}
		if _, duplicate := physicalPorts[node.GetName()]; duplicate {
			return nil, fmt.Errorf("duplicate physical topology node %q", node.GetName())
		}
		ports := make(map[string]int32)
		for portIndex, port := range node.GetPorts() {
			if port == nil || port.GetId() == "" {
				return nil, fmt.Errorf("invalid physical topology port on %s at ports[%d]: port is nil or has an empty ID", node.GetName(), portIndex)
			}
			if _, duplicate := ports[port.GetId()]; duplicate {
				return nil, fmt.Errorf("duplicate physical topology port %s/%s", node.GetName(), port.GetId())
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
			return fmt.Errorf("duplicate configuration update node %s", nodeDelta.NodeID)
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
			return fmt.Errorf("configuration update node %s has no port updates", nodeDelta.NodeID)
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
			return fmt.Errorf("duplicate configuration update port %s/%s", nodeDelta.NodeID, portDelta.PortID)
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
				"configuration update port %s/%s has no supported updates",
				nodeDelta.NodeID, portDelta.PortID,
			)
		}

		if len(portDelta.GCL) > 0 {
			gcl, err := mergeResponseGCL(port.Gcl, portDelta.GCL)
			if err != nil {
				return fmt.Errorf("apply GCL: node %q, port %q: %w", nodeDelta.NodeID, portDelta.PortID, err)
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
			return fmt.Errorf("duplicate queue update %s/%s/%d", nodeID, portDelta.PortID, queueDelta.QueueID)
		}
		seenQueues[queueDelta.QueueID] = true
		if queueCount <= 0 || uint64(queueDelta.QueueID) >= uint64(queueCount) {
			if queueCount <= 0 {
				return fmt.Errorf("queue %s/%s/%d is outside the %d physical queues: node %q, port %q has no valid physical queue count (%d)", nodeID, portDelta.PortID, queueDelta.QueueID, queueCount, nodeID, portDelta.PortID, queueCount)
			}
			return fmt.Errorf("queue %s/%s/%d is outside the %d physical queues: node %q, port %q has valid queue IDs 0 to %d, but the optimizer requested queue %d", nodeID, portDelta.PortID, queueDelta.QueueID, queueCount, nodeID, portDelta.PortID, queueCount-1, queueDelta.QueueID)
		}
		if len(queueDelta.CBS) == 0 {
			return fmt.Errorf("queue update %s/%s/%d has no CBS records", nodeID, portDelta.PortID, queueDelta.QueueID)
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
			return fmt.Errorf("duplicate CBS record for %s/%s/%d", nodeID, portID, queueDelta.QueueID)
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

func ensureModelChanged(clone, original *forwardingplane.ForwardingPlaneModel) error {
	if proto.Equal(clone, original) {
		return fmt.Errorf("response update did not change the preserved forwarding-plane model: the applicable changes produced a model identical to the original")
	}
	return nil
}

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

// Native stream configuration updates support paths,
// transmission offsets and queue assignments.
// Pointers distinguish omitted numeric fields from explicit zero values.
type nativeStreamID struct {
	MacAddress string  `json:"macAddress"`
	UniqueID   *uint32 `json:"uniqueId"`
}
type nativeRouteHop struct {
	HopNumber     *uint32 `json:"hopNumber"`
	BridgeID      string  `json:"bridgeId"`
	IngressPortID string  `json:"ingressPortId"`
	EgressPortID  string  `json:"egressPortId"`
}
type nativeStreamConfigurationUpdate struct {
	Path              []nativeRouteHop `json:"path"`
	TimeAwareOffsetNs *uint64          `json:"timeAwareOffsetNs"`
	QueueAssignments  json.RawMessage  `json:"queueAssignments,omitempty"`
}
type nativeStreamUpdate struct {
	StreamID      *nativeStreamID                  `json:"streamId"`
	Configuration *nativeStreamConfigurationUpdate `json:"configuration"`
}
type nativeStreamKey struct {
	MacAddress string
	UniqueID   uint32
}

func applyStreamConfigurationUpdates(model *forwardingplane.ForwardingPlaneModel, raw json.RawMessage) error {
	var updates []nativeStreamUpdate
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&updates); err != nil {
		return fmt.Errorf("invalid or unsupported stream route update: %w", err)
	}
	if len(updates) == 0 {
		return fmt.Errorf("stream route updates must be nonempty")
	}

	// Resolve native identities only; do not merge by list position or by the
	// OaaS-only string definition.id. Duplicate original identities fail closed.
	originals := make(map[nativeStreamKey]*forwardingplane.StreamModel)
	for i, item := range model.GetStreams() {
		if item == nil || item.GetDefinition() == nil || item.GetDefinition().GetStreamId() == nil {
			return fmt.Errorf("original streams[%d] is missing its definition or stream identity", i)
		}
		identity := item.GetDefinition().GetStreamId()
		if identity.GetMacAddress() == "" {
			return fmt.Errorf("original streams[%d] has an empty MAC address", i)
		}
		key := nativeStreamKey{identity.GetMacAddress(), identity.GetUniqueId()}
		if _, exists := originals[key]; exists {
			return fmt.Errorf("duplicate original stream identity %s/%d", key.MacAddress, key.UniqueID)
		}
		originals[key] = item
	}

	seen := make(map[nativeStreamKey]bool)
	for i, update := range updates {

		// An omitted path preserves the existing route, whereas
		// an explicitly empty path requests route removal.
		// Route clearing is not supported by the current native
		// adapter. Reject it explicitly to avoid silently ignoring
		// a requested configuration change.
		if update.Configuration != nil &&
			update.Configuration.Path != nil &&
			len(update.Configuration.Path) == 0 {
			return fmt.Errorf(
				"stream update %d: path clearing is not supported", i)
		}
		if update.StreamID == nil || update.StreamID.MacAddress == "" || update.StreamID.UniqueID == nil ||
			update.Configuration == nil ||
			(len(update.Configuration.Path) == 0 &&
				update.Configuration.TimeAwareOffsetNs == nil &&
				len(update.Configuration.QueueAssignments) == 0) {
			return fmt.Errorf("stream update %d requires composite streamId and supported configuration changes", i)
		}
		key := nativeStreamKey{update.StreamID.MacAddress, *update.StreamID.UniqueID}
		if seen[key] {
			return fmt.Errorf("duplicate route update for stream %s/%d", key.MacAddress, key.UniqueID)
		}
		seen[key] = true
		original, exists := originals[key]
		if !exists {
			return fmt.Errorf("route update refers to unknown original stream %s/%d", key.MacAddress, key.UniqueID)
		}

		if cfgID := original.GetConfiguration().GetStreamId(); cfgID != nil &&
			!proto.Equal(cfgID, original.GetDefinition().GetStreamId()) {
			return fmt.Errorf("original stream configuration identity differs from definition for %s/%d", key.MacAddress, key.UniqueID)
		}

		hops := make([]*streamconfig.StreamHop, 0, len(update.Configuration.Path))
		for j, hop := range update.Configuration.Path {
			if hop.HopNumber == nil || *hop.HopNumber != uint32(j) ||
				hop.BridgeID == "" || hop.IngressPortID == "" || hop.EgressPortID == "" {
				return fmt.Errorf("stream %s/%d has invalid hop %d", key.MacAddress, key.UniqueID, j)
			}
			hops = append(hops, &streamconfig.StreamHop{
				HopNumber: *hop.HopNumber, BridgeId: hop.BridgeID,
				IngressPortId: hop.IngressPortID, EgressPortId: hop.EgressPortID,
			})
		}
		if original.Configuration == nil {
			// A new configuration needs its identity. For an existing one,
			// preserve all fields (including an absent streamId) except path.
			original.Configuration = &streamconfig.StreamConfiguration{
				StreamId: proto.Clone(original.GetDefinition().GetStreamId()).(*stream.StreamId),
			}
		}
		// Apply the validated path regardless of whether an existing
		// path is present. Routing authorization is the responsibility
		// of contextual response validation, not native translation.
		if len(update.Configuration.QueueAssignments) > 0 {
			// Interpret explicit assignments against the resulting path.
			path := original.Configuration.GetPath()
			if len(hops) > 0 {
				path = hops
			}
			assignments, err := decodeResponseQueueAssignments(model, path, update.Configuration.QueueAssignments)
			if err != nil {
				return fmt.Errorf("stream %s/%d: %w", key.MacAddress, key.UniqueID, err)
			}
			original.Configuration.QueueAssignments = assignments
		} else if len(update.Configuration.Path) > 0 {
			// Ensure preserved queue assignments remain valid
			// for the returned path.
			for _, assignment := range original.Configuration.GetQueueAssignments() {
				newHop := findUniqueEgressHop(hops, assignment.GetEgressPortId())

				if newHop == nil {
					return fmt.Errorf(
						"stream %s/%d would retain a stale or ambiguous queue assignment",
						key.MacAddress, key.UniqueID,
					)
				}

				oldPath := original.Configuration.GetPath()

				if len(oldPath) > 0 {
					oldHop := findUniqueEgressHop(oldPath, assignment.GetEgressPortId())

					if oldHop == nil ||
						oldHop.GetBridgeId() != newHop.GetBridgeId() {
						return fmt.Errorf(
							"stream %s/%d would retain an incompatible queue assignment",
							key.MacAddress, key.UniqueID,
						)
					}
				}
			}
		}
		if len(hops) > 0 {
			original.Configuration.Path = hops
		}
		if update.Configuration.TimeAwareOffsetNs != nil {
			original.Configuration.TimeAwareOffsetNs =
				proto.Uint64(*update.Configuration.TimeAwareOffsetNs)
		}
	}
	return nil
}

func findOrAppendNodeConfig(config *topology_config.TopologyConfig, nodeID string) (*topology_config.NodeConfig, error) {
	var found *topology_config.NodeConfig
	for _, item := range config.GetNodeConfigs() {
		if item == nil {
			return nil, fmt.Errorf("nil original node configuration")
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
			return nil, fmt.Errorf("nil original port configuration")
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
			return nil, false, fmt.Errorf("nil original queue configuration")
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
			return nil, false, fmt.Errorf("nil original CBS configuration")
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
		return nil, err
	}

	var entries []map[string]json.RawMessage

	if err := json.Unmarshal(data["entries"], &entries); err != nil {
		return nil, err
	}

	// These OaaS annotations have no corresponding CNC fields.
	for _, entry := range entries {
		delete(entry, "startTimeNs")
		delete(entry, "streamIds")
		delete(entry, "openTrafficClasses")
	}

	encoded, err := json.Marshal(entries)
	if err != nil {
		return nil, err
	}

	data["entries"] = encoded

	nativeJSON, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}

	var gcl qbv.GateControlList

	if err := protojson.Unmarshal(nativeJSON, &gcl); err != nil {
		return nil, err
	}

	if gcl.GetCycleTime() == 0 || len(gcl.GetEntries()) == 0 {
		return nil, fmt.Errorf("incomplete GCL schedule")
	}
	// A native CNC GCL entry requires a gate-state bitmap.
	// Do not infer gate states from OaaS annotations.
	for _, entry := range gcl.GetEntries() {
		if len(entry.GetGateStates()) == 0 {
			return nil, fmt.Errorf(
				"GCL entry %d has no gate-state bitmap",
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
		return nil, err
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

// decodeResponseQueueAssignments maps a supplied replacement list to native
// queues on the effective path. An explicit empty list clears assignments.
func decodeResponseQueueAssignments(
	model *forwardingplane.ForwardingPlaneModel,
	path []*streamconfig.StreamHop,
	raw json.RawMessage,
) ([]*streamconfig.QueueAssignment, error) {
	var entries []struct {
		EgressPortID string  `json:"egressPortId"`
		QueueID      *uint32 `json:"queueId"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil || entries == nil {
		return nil, fmt.Errorf("queueAssignments must be an array of native queue assignments")
	}

	assignments := make([]*streamconfig.QueueAssignment, 0, len(entries))
	for _, entry := range entries {
		if entry.EgressPortID == "" || entry.QueueID == nil {
			return nil, fmt.Errorf("queue assignment requires egressPortId and queueId")
		}
		hop := findUniqueEgressHop(path, entry.EgressPortID)
		if hop == nil {
			return nil, fmt.Errorf("queue assignment port %q is absent or ambiguous on the resulting path", entry.EgressPortID)
		}

		// Resolve the native physical port using the bridge and egress port.
		var queueCount int32
		nodeMatches, portMatches := 0, 0
		for _, node := range model.GetTopology().GetNodes() {
			if node.GetName() != hop.GetBridgeId() {
				continue
			}
			nodeMatches++
			for _, port := range node.GetPorts() {
				if port.GetId() == entry.EgressPortID {
					portMatches++
					queueCount = port.GetNumberOfQueues()
				}
			}
		}
		if nodeMatches != 1 || portMatches != 1 || queueCount <= 0 ||
			uint64(*entry.QueueID) >= uint64(queueCount) {
			return nil, fmt.Errorf("queue assignment %s/%s/%d cannot be mapped to a physical queue",
				hop.GetBridgeId(), entry.EgressPortID, *entry.QueueID)
		}
		assignments = append(assignments, &streamconfig.QueueAssignment{
			EgressPortId: entry.EgressPortID,
			QueueId:      *entry.QueueID,
		})
	}
	return assignments, nil
}

// findUniqueEgressHop resolves a port to exactly one path hop.
func findUniqueEgressHop(
	path []*streamconfig.StreamHop,
	portID string,
) *streamconfig.StreamHop {
	var found *streamconfig.StreamHop

	for _, hop := range path {
		if hop != nil && hop.GetEgressPortId() == portID {
			if found != nil {
				return nil
			}
			found = hop
		}
	}

	return found
}
