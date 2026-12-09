package internalOptimizer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"

	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

type nativeAdditionEntry struct {
	Definition    json.RawMessage `json:"definition"`
	Configuration json.RawMessage `json:"configuration"`
}

type nativeAdditionDefinition struct {
	ID                     string          `json:"id"`
	StreamID               *nativeStreamID `json:"streamId"`
	TalkerNodeID           string          `json:"talkerNodeId"`
	ListenerNodeIDs        []string        `json:"listenerNodeIds"`
	TrafficClassID         json.RawMessage `json:"trafficClassId"`
	TalkerApplicationID    json.RawMessage `json:"talkerApplicationId"`
	ListenerApplicationIDs json.RawMessage `json:"listenerApplicationIds"`
	IntraClassPriority     json.RawMessage `json:"intraClassPriority"`
}

type nativeAdditionConfiguration struct {
	nativeStreamConfigurationUpdate

	PCP      *uint32         `json:"pcp"`
	VlanID   *uint32         `json:"vlanId"`
	Enabled  *bool           `json:"enabled"`
	StreamID *nativeStreamID `json:"streamId"`
}

// Decodes stream additions from the validated response.
func decodeStreamAdditions(
	raw json.RawMessage,
) ([]nativeAdditionEntry, error) {

	var additions []nativeAdditionEntry

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&additions); err != nil {
		return nil, fmt.Errorf("could not decode streamAdditions from the optimizer response: %w", err)
	}

	return additions, nil
}

// Prepares all staged-stream configurations before application.
func prepareStreamAdditions(
	model *forwardingplane.ForwardingPlaneModel,
	additions []nativeAdditionEntry,
) ([]preparedNativeStreamUpdate, error) {

	streams, err := indexNativeStreams(model)
	if err != nil {
		return nil, err
	}

	var prepared []preparedNativeStreamUpdate
	seen := make(map[*forwardingplane.StreamModel]bool)

	for i, addition := range additions {

		staged, err := resolveStagedStream(
			streams, addition.Definition,
		)
		if err != nil {
			return nil, fmt.Errorf("streamAdditions[%d]: %w", i, err)
		}

		if seen[staged] {
			return nil, fmt.Errorf("duplicate staged stream addition at streamAdditions[%d]; this stream has already been included in the response", i)
		}
		seen[staged] = true

		update, err := prepareAdditionConfiguration(
			model, staged, addition.Configuration,
		)
		if err != nil {
			return nil, fmt.Errorf("streamAdditions[%d], MAC %q, unique ID %d: %w", i, staged.GetDefinition().GetStreamId().GetMacAddress(), staged.GetDefinition().GetStreamId().GetUniqueId(), err)
		}

		prepared = append(prepared, update)
	}

	return prepared, nil
}

// Resolves the returned stream against the native FPM.
func resolveStagedStream(
	streams map[nativeStreamKey]*forwardingplane.StreamModel,
	raw json.RawMessage,
) (*forwardingplane.StreamModel, error) {

	var definition nativeAdditionDefinition

	if err := json.Unmarshal(raw, &definition); err != nil {
		return nil, fmt.Errorf("could not read the returned stream definition as JSON: %w", err)
	}

	if definition.StreamID == nil ||
		definition.StreamID.UniqueID == nil {
		return nil, fmt.Errorf("missing stream identity; streamId and uniqueId are required to locate the staged stream")
	}

	key := nativeStreamKey{
		MacAddress: definition.StreamID.MacAddress,
		UniqueID:   *definition.StreamID.UniqueID,
	}

	staged, exists := streams[key]
	if !exists {
		return nil, fmt.Errorf("stream MAC %q, unique ID %d was not staged; no matching stream exists in the saved forwarding-plane model", key.MacAddress, key.UniqueID)
	}

	if err := validateStagedDefinition(
		staged, definition, key,
	); err != nil {
		return nil, fmt.Errorf("stream MAC %q, unique ID %d: %w", key.MacAddress, key.UniqueID, err)
	}

	return staged, nil
}

// Checks compatibility with the preserved native stream definition.
func validateStagedDefinition(
	staged *forwardingplane.StreamModel,
	definition nativeAdditionDefinition,
	key nativeStreamKey,
) error {

	if definition.TalkerApplicationID != nil ||
		definition.ListenerApplicationIDs != nil ||
		definition.IntraClassPriority != nil {
		return fmt.Errorf("unsupported stream definition fields; this CNC adapter does not support talkerApplicationId, listenerApplicationIds or intraClassPriority in stream additions")
	}

	original := staged.GetDefinition()

	if definition.ID != requestadapter.StreamKey(
		key.MacAddress, key.UniqueID,
	) {
		return fmt.Errorf("stream identity mismatch; the returned definition ID does not match the expected ID %q", requestadapter.StreamKey(key.MacAddress, key.UniqueID))
	}

	if definition.TalkerNodeID == "" ||
		definition.TalkerNodeID != original.GetTalkerNodeId() {
		return fmt.Errorf("incompatible talker endpoint: received %q, expected the saved talker node %q", definition.TalkerNodeID, original.GetTalkerNodeId())
	}

	if len(definition.ListenerNodeIDs) != 1 ||
		!reflect.DeepEqual(
			definition.ListenerNodeIDs,
			original.GetListenerNodeIds(),
		) {
		return fmt.Errorf("incompatible or unsupported listener endpoints: received %q, saved listeners %q; this adapter requires exactly one unchanged physical listener", definition.ListenerNodeIDs, original.GetListenerNodeIds())
	}

	if definition.TrafficClassID != nil {
		var trafficClass string

		if err := json.Unmarshal(
			definition.TrafficClassID, &trafficClass,
		); err != nil ||
			trafficClass != original.GetTrafficClassId() {
			return fmt.Errorf("incompatible traffic class: expected the saved traffic class %q; the returned value is invalid or different", original.GetTrafficClassId())
		}
	}

	return nil
}

// Reuses the common stream configuration preparation.
func prepareAdditionConfiguration(
	model *forwardingplane.ForwardingPlaneModel,
	staged *forwardingplane.StreamModel,
	raw json.RawMessage,
) (preparedNativeStreamUpdate, error) {

	var result preparedNativeStreamUpdate
	var update nativeAdditionConfiguration

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&update); err != nil {
		return result, fmt.Errorf("could not decode the returned staged-stream configuration: %w", err)
	}

	if err := validateAdditionConfiguration(staged, update); err != nil {
		return result, err
	}

	config, err := prepareStreamConfiguration(
		model,
		staged,
		&update.nativeStreamConfigurationUpdate,
	)
	if err != nil {
		return result, err
	}

	if update.PCP != nil {
		config.Pcp = update.PCP
	}

	return preparedNativeStreamUpdate{
		Stream:        staged,
		Configuration: config,
	}, nil
}

// Checks native requirements specific to staged streams.
func validateAdditionConfiguration(
	staged *forwardingplane.StreamModel,
	update nativeAdditionConfiguration,
) error {

	if len(update.Path) == 0 {
		return fmt.Errorf("staged stream requires a nonempty path; the optimizer must return at least one route hop")
	}

	current := staged.GetConfiguration()
	identity := staged.GetDefinition().GetStreamId()

	if update.StreamID != nil {
		if update.StreamID.UniqueID == nil ||
			update.StreamID.MacAddress != identity.GetMacAddress() ||
			*update.StreamID.UniqueID != identity.GetUniqueId() {
			return fmt.Errorf("configuration stream identity mismatch; the returned configuration must identify the same stream as its saved definition")
		}
	}

	if update.Enabled != nil &&
		*update.Enabled != current.GetEnabled() {
		return fmt.Errorf("unsupported enabled change: received %t, expected the saved enabled state %t", *update.Enabled, current.GetEnabled())
	}

	if update.PCP != nil && current != nil &&
		current.Pcp != nil && *current.Pcp != *update.PCP {
		return fmt.Errorf("conflicting native PCP: received priority %d, expected the saved priority %d", *update.PCP, *current.Pcp)
	}

	// Accept the echoed VLAN only; native VLAN modifications are not supported.
	// prepareStreamConfiguration preserves the VLAN when cloning the saved configuration.
	if update.VlanID != nil {
		if current == nil || current.VlanId == nil {
			return fmt.Errorf("cannot reconcile returned VLAN ID %d: the saved native VLAN is absent", *update.VlanID)
		}
		if *current.VlanId != *update.VlanID {
			return fmt.Errorf("conflicting native VLAN: received VLAN ID %d, expected the saved VLAN ID %d", *update.VlanID, *current.VlanId)
		}
	}

	return nil
}
