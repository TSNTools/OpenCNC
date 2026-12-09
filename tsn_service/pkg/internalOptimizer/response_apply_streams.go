package internalOptimizer

import (
	"OpenCNC/common/structures/stream"
	"bytes"
	"encoding/json"
	"fmt"

	streamconfig "OpenCNC/common/structures/stream_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/proto"
)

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

// ********************************** //

func prepareNativeStreamUpdates(
	model *forwardingplane.ForwardingPlaneModel,
	updates []nativeStreamUpdate,
) ([]preparedNativeStreamUpdate, error) {

	streams, err := indexNativeStreams(model)
	if err != nil {
		return nil, err
	}

	var prepared []preparedNativeStreamUpdate
	seen := make(map[nativeStreamKey]bool)

	for i, update := range updates {
		if update.StreamID == nil ||
			update.StreamID.UniqueID == nil {
			return nil, fmt.Errorf("missing stream identity in streams[%d]; streamId and uniqueId are required", i)
		}

		key := nativeStreamKey{
			update.StreamID.MacAddress,
			*update.StreamID.UniqueID,
		}

		if seen[key] {
			return nil, fmt.Errorf("duplicate stream update: MAC %q, unique ID %d; the response updates this stream more than once", key.MacAddress, key.UniqueID)
		}
		seen[key] = true

		original, exists := streams[key]
		if !exists {
			return nil, fmt.Errorf("unknown native stream: MAC %q, unique ID %d; no matching stream exists in the saved FPM", key.MacAddress, key.UniqueID)
		}

		config, err := prepareStreamConfiguration(
			model, original, update.Configuration,
		)
		if err != nil {
			return nil, fmt.Errorf("stream MAC %q, unique ID %d: %w", key.MacAddress, key.UniqueID, err)
		}

		prepared = append(prepared, preparedNativeStreamUpdate{
			Stream:        original,
			Configuration: config,
		})
	}

	return prepared, nil
}

func prepareStreamConfiguration(
	model *forwardingplane.ForwardingPlaneModel,
	original *forwardingplane.StreamModel,
	update *nativeStreamConfigurationUpdate,
) (*streamconfig.StreamConfiguration, error) {

	if update == nil ||
		(len(update.Path) == 0 &&
			update.TimeAwareOffsetNs == nil &&
			len(update.QueueAssignments) == 0) {
		return nil, fmt.Errorf("no supported stream configuration changes; expected a path, transmission offset or queue assignments")
	}

	identity := original.GetDefinition().GetStreamId()

	if cfgID := original.GetConfiguration().GetStreamId(); cfgID != nil &&
		!proto.Equal(cfgID, identity) {
		return nil, fmt.Errorf("native stream identity mismatch; the saved stream configuration and definition identify different streams")
	}

	var config *streamconfig.StreamConfiguration

	if original.Configuration == nil {
		config = &streamconfig.StreamConfiguration{
			StreamId: proto.Clone(identity).(*stream.StreamId),
		}
	} else {
		config = proto.Clone(original.Configuration).(*streamconfig.StreamConfiguration)
	}

	hops, err := convertStreamPath(update.Path)
	if err != nil {
		return nil, err
	}

	if err := prepareStreamQueueAssignments(
		model, config, hops, update.QueueAssignments,
	); err != nil {
		return nil, err
	}

	if len(hops) > 0 {
		config.Path = hops
	}

	if update.TimeAwareOffsetNs != nil {
		config.TimeAwareOffsetNs = proto.Uint64(
			*update.TimeAwareOffsetNs,
		)
	}

	return config, nil
}

func convertStreamPath(
	path []nativeRouteHop,
) ([]*streamconfig.StreamHop, error) {

	if path == nil {
		return nil, nil
	}

	if len(path) == 0 {
		return nil, fmt.Errorf("path clearing is not supported; CNC cannot apply an empty replacement path")
	}

	hops := make([]*streamconfig.StreamHop, 0, len(path))

	for i, hop := range path {
		if hop.HopNumber == nil ||
			*hop.HopNumber != uint32(i) ||
			hop.BridgeID == "" ||
			hop.IngressPortID == "" ||
			hop.EgressPortID == "" {
			return nil, fmt.Errorf("invalid stream hop %d: expected hopNumber %d and nonempty bridgeId, ingressPortId and egressPortId (bridge %q, ingress %q, egress %q)", i, i, hop.BridgeID, hop.IngressPortID, hop.EgressPortID)
		}

		hops = append(hops, &streamconfig.StreamHop{
			HopNumber:     *hop.HopNumber,
			BridgeId:      hop.BridgeID,
			IngressPortId: hop.IngressPortID,
			EgressPortId:  hop.EgressPortID,
		})
	}

	return hops, nil
}

func prepareStreamQueueAssignments(
	model *forwardingplane.ForwardingPlaneModel,
	config *streamconfig.StreamConfiguration,
	hops []*streamconfig.StreamHop,
	raw json.RawMessage,
) error {

	if len(raw) > 0 {
		path := config.GetPath()

		if len(hops) > 0 {
			path = hops
		}

		assignments, err := decodeResponseQueueAssignments(
			model, path, raw,
		)
		if err != nil {
			return err
		}

		config.QueueAssignments = assignments
		return nil
	}

	if len(hops) == 0 {
		return nil
	}

	for _, assignment := range config.GetQueueAssignments() {
		portID := assignment.GetEgressPortId()

		newHop := findUniqueEgressHop(hops, portID)

		if newHop == nil {
			return fmt.Errorf("stale or ambiguous queue assignment for egress port %q; the port is absent or appears more than once on the new path", portID)
		}

		if len(config.GetPath()) > 0 {
			oldHop := findUniqueEgressHop(config.GetPath(), portID)

			if oldHop == nil ||
				oldHop.GetBridgeId() != newHop.GetBridgeId() {
				return fmt.Errorf("incompatible queue assignment for egress port %q; the original hop is missing, ambiguous or belongs to a different bridge", portID)
			}
		}
	}

	return nil
}

func indexNativeStreams(
	model *forwardingplane.ForwardingPlaneModel,
) (map[nativeStreamKey]*forwardingplane.StreamModel, error) {

	streams := make(map[nativeStreamKey]*forwardingplane.StreamModel)

	for i, item := range model.GetStreams() {
		identity := item.GetDefinition().GetStreamId()

		if identity == nil || identity.GetMacAddress() == "" {
			return nil, fmt.Errorf("invalid native stream identity at FPM streams[%d]; the saved stream has no stream ID or MAC address", i)
		}

		key := nativeStreamKey{
			identity.GetMacAddress(),
			identity.GetUniqueId(),
		}

		if _, exists := streams[key]; exists {
			return nil, fmt.Errorf("duplicate native stream: MAC %q, unique ID %d; the saved FPM contains more than one stream with this identity", key.MacAddress, key.UniqueID)
		}

		streams[key] = item
	}

	return streams, nil
}

func applyStreamConfigurationUpdates(
	model *forwardingplane.ForwardingPlaneModel,
	raw json.RawMessage,
) error {

	updates, err := decodeStreamUpdates(raw)
	if err != nil {
		return err
	}

	prepared, err := prepareNativeStreamUpdates(model, updates)
	if err != nil {
		return err
	}

	for _, update := range prepared {
		update.Stream.Configuration = update.Configuration
	}

	return nil
}

func decodeStreamUpdates(
	raw json.RawMessage,
) ([]nativeStreamUpdate, error) {

	var updates []nativeStreamUpdate

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&updates); err != nil {
		return nil, fmt.Errorf(
			"unsupported or invalid stream update; CNC could not decode the returned stream configuration: %w", err,
		)
	}

	return updates, nil
}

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
	if err := decoder.Decode(&entries); err != nil {
		return nil, fmt.Errorf("queueAssignments must be an array of native queue assignments: %w", err)
	}
	if entries == nil {
		return nil, fmt.Errorf("queueAssignments must be an array of native queue assignments, not null")
	}

	assignments := make([]*streamconfig.QueueAssignment, 0, len(entries))
	for i, entry := range entries {
		if entry.EgressPortID == "" || entry.QueueID == nil {
			return nil, fmt.Errorf("queue assignment at index %d requires a nonempty egressPortId and a queueId", i)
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
			if nodeMatches != 1 || portMatches != 1 {
				return nil, fmt.Errorf("queue assignment %s/%s/%d cannot be mapped to a physical queue; expected one matching node and port, found %d nodes and %d ports", hop.GetBridgeId(), entry.EgressPortID, *entry.QueueID, nodeMatches, portMatches)
			}
			if queueCount <= 0 {
				return nil, fmt.Errorf("queue assignment %s/%s/%d cannot be mapped to a physical queue; the saved port has an invalid queue count (%d)", hop.GetBridgeId(), entry.EgressPortID, *entry.QueueID, queueCount)
			}
			return nil, fmt.Errorf("queue assignment %s/%s/%d cannot be mapped to a physical queue; this port supports %d queues, valid queue IDs are 0 to %d", hop.GetBridgeId(), entry.EgressPortID, *entry.QueueID, queueCount, queueCount-1)
		}
		assignments = append(assignments, &streamconfig.QueueAssignment{
			EgressPortId: entry.EgressPortID,
			QueueId:      *entry.QueueID,
		})
	}
	return assignments, nil
}
