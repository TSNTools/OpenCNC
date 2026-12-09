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
