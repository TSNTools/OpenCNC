// Applies validated optimizer configuration changes to a
// copy of the preserved native forwarding-plane model.
package internalOptimizer

import (
	"encoding/json"
	"fmt"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/proto"
)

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

func extractResponseChanges(
	raw json.RawMessage,
) (map[string]json.RawMessage, error) {

	var response struct {
		Solution struct {
			Changes map[string]json.RawMessage `json:"changes"`
		} `json:"solution"`
	}

	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, fmt.Errorf("extract response changes: %w", err)
	}

	return response.Solution.Changes, nil
}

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

func cloneFPM(original *forwardingplane.ForwardingPlaneModel) (*forwardingplane.ForwardingPlaneModel, error) {
	clone, ok := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	if !ok || clone == nil {
		return nil, fmt.Errorf("clone original forwarding-plane model failed")
	}
	return clone, nil
}

func applyChanges(
	clone *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) error {

	if err := applyStreamChanges(clone, changes); err != nil {
		return err
	}

	if err := applyConfigurationChanges(clone, changes); err != nil {
		return err
	}

	return nil
}

func applyValidatedOptimizerResponse(
	validated *validatedOptimizationResult,
) (*forwardingplane.ForwardingPlaneModel, error) {

	if validated == nil || validated.Validation == nil {
		return nil, fmt.Errorf("validated optimizer result is required")
	}

	changes, err := extractResponseChanges(validated.OptimizerResult)
	if err != nil {
		return nil, err
	}

	if err := validateNativeChanges(validated.OriginalFPM, changes); err != nil {
		return nil, err
	}

	clone, err := cloneFPM(validated.OriginalFPM)
	if err != nil {
		return nil, err
	}

	if err := applyChanges(clone, changes); err != nil {
		return nil, err
	}

	return clone, nil
}
