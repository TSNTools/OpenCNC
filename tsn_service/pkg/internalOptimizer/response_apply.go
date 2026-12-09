// Applies validated optimizer configuration changes to a
// copy of the preserved native forwarding-plane model.
package internalOptimizer

import (
	"encoding/json"
	"fmt"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/proto"
)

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

func cloneFPM(original *forwardingplane.ForwardingPlaneModel) (*forwardingplane.ForwardingPlaneModel, error) {
	clone, ok := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	if !ok || clone == nil {
		return nil, fmt.Errorf("clone original forwarding-plane model failed")
	}
	return clone, nil
}

func applyNativeFPMChanges(
	model *forwardingplane.ForwardingPlaneModel,
	prepared *preparedNativeChanges,
) {
	for _, update := range prepared.Streams {
		update.Stream.Configuration = update.Configuration
	}

	if prepared.Configuration != nil {
		model.Configuration = prepared.Configuration
	}
}
