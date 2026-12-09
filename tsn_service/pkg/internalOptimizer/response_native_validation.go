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
		return fmt.Errorf("original FPM is missing")
	}

	if originalFPM.GetTopology() == nil {
		return fmt.Errorf("original FPM has no topology")
	}

	for category := range changes {
		switch category {
		case "configuration", "streams", "streamAdditions":
			// Supported change categories.

		default:
			return fmt.Errorf(
				"unsupported native change category: %s",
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
			return nil, err
		}

		prepared.Streams, err = prepareStreamAdditions(model, additions)
		if err != nil {
			return nil, err
		}
	}

	if raw, exists := changes["streams"]; exists {
		updates, err := decodeStreamUpdates(raw)
		if err != nil {
			return nil, err
		}

		streams, err := prepareNativeStreamUpdates(model, updates)
		if err != nil {
			return nil, err
		}

		prepared.Streams = append(prepared.Streams, streams...)
	}

	if raw, exists := changes["configuration"]; exists {
		config, err := prepareTopologyConfiguration(model, raw)
		if err != nil {
			return nil, err
		}

		prepared.Configuration = config
	}

	seen := make(map[*forwardingplane.StreamModel]bool)

	for _, update := range prepared.Streams {
		if seen[update.Stream] {
			return nil, fmt.Errorf("conflicting stream updates")
		}
		seen[update.Stream] = true
	}
	return prepared, nil
}
