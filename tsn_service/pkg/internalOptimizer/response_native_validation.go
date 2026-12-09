package internalOptimizer

import (
	"encoding/json"
	"fmt"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

func validateNativeChanges(
	originalFPM *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) error {

	if originalFPM == nil {
		return fmt.Errorf("original FPM is missing; there is no saved forwarding-plane model to update")
	}

	if originalFPM.GetTopology() == nil {
		return fmt.Errorf("original FPM has no topology; CNC cannot check the changes against the original network")
	}

	for category := range changes {
		switch category {
		case "configuration", "streams", "streamAdditions":
			// Supported change categories.

		default:
			return fmt.Errorf(
				"unsupported native change category: %q; this CNC adapter supports only configuration, streams and streamAdditions",
				category,
			)
		}
	}

	return nil
}

func prepareNativeChanges(
	model *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) (*preparedNativeChanges, error) {

	prepared := &preparedNativeChanges{}

	if raw, exists := changes["streamAdditions"]; exists {
		additions, err := decodeStreamAdditions(raw)
		if err != nil {
			return nil, fmt.Errorf("could not read streamAdditions from the optimizer result: %w", err)
		}

		prepared.Streams, err = prepareStreamAdditions(model, additions)
		if err != nil {
			return nil, fmt.Errorf("could not prepare stream additions for the native forwarding-plane model: %w", err)
		}
	}

	if raw, exists := changes["streams"]; exists {
		updates, err := decodeStreamUpdates(raw)
		if err != nil {
			return nil, fmt.Errorf("could not read existing-stream updates from the optimizer result: %w", err)
		}

		streams, err := prepareNativeStreamUpdates(model, updates)
		if err != nil {
			return nil, fmt.Errorf("could not prepare updates to existing streams in the native forwarding-plane model: %w", err)
		}

		prepared.Streams = append(prepared.Streams, streams...)
	}

	if raw, exists := changes["configuration"]; exists {
		config, err := prepareTopologyConfiguration(model, raw)
		if err != nil {
			return nil, fmt.Errorf("could not prepare network configuration changes for the native forwarding-plane model: %w", err)
		}

		prepared.Configuration = config
	}

	seen := make(map[*forwardingplane.StreamModel]bool)

	for _, update := range prepared.Streams {
		if seen[update.Stream] {
			return nil, fmt.Errorf("conflicting stream updates; the same native stream has more than one prepared update, and CNC cannot safely merge them")
		}
		seen[update.Stream] = true
	}
	return prepared, nil
}
