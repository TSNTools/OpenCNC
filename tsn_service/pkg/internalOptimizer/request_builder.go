// Combines CNC's task and forwarding plane with our configured mechanism, then calls the existing v1.4 converter.
package internalOptimizer

import (
	"OpenCNC/common/structures/devicemodelregistry"
	"OpenCNC/common/structures/uni"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwarding_plane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"
	"fmt"
)

func buildOaaSRequest(
	task *optimizer.OptimizationTask,
	fpm *forwarding_plane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
	usePredefinedRoutes bool,
	uniRequests ...*uni.Request,
) ([]byte, error) {
	if task == nil || fpm == nil {
		return nil, fmt.Errorf("optimization task and forwarding plane are required")
	}

	// Overlay UNI PCP on a request-only copy. native fpm is unchanged
	requestFPM, err := withUNIPCP(fpm, uniRequests)
	if err != nil {
		return nil, fmt.Errorf("UNI PCP input: %w", err)
	}

	options, err := buildRequestOptions(
		requestFPM, usePredefinedRoutes,
	)
	if err != nil {
		return nil, err
	}

	requestFPM, err = fillMissingPCPToQueueMappings(requestFPM)
	if err != nil {
		return nil, fmt.Errorf("PCP-to-queue fallback: %w", err)
	}

	if err := setStreamChangeMarkers(task, requestFPM, &options, uniRequests...); err != nil {
		return nil, err
	}

	if len(deviceModels) > 0 {
		additional, err := prepareHardwareCapabilities(
			requestFPM, deviceModels,
		)
		if err != nil {
			return nil, err
		}

		options.AdditionalCapabilities = additional
	}

	return requestadapter.BuildOptimizerRequest(
		task,
		requestFPM,
		requestadapter.SchemaJSON(),
		options,
	)

}

// Interprets stream changes from CNC information and assigns contract markers.
func setStreamChangeMarkers(
	task *optimizer.OptimizationTask,
	fpm *forwarding_plane.ForwardingPlaneModel,
	options *requestadapter.RequestOptions,
	uniRequests ...*uni.Request,
) error {
	var marker string
	switch task.GetIntent() {
	case optimizer.Intent_INITIAL_CONFIGURATION:
		// Change markers are only used for reconfiguration.
		return nil
	case optimizer.Intent_ADD_STREAM:
		marker = "add"
	case optimizer.Intent_REMOVE_STREAM:

		marker = "remove"
	default:
		// Extend the interpretation here when CNC provides authoritative
		// change information for other intents (task, UNI requests or FPM).
		return fmt.Errorf("stream change interpretation for intent %s is not implemented", task.GetIntent())
	}

	changes, err := streamChangesFromUNI(uniRequests, marker)
	if err != nil {
		return fmt.Errorf("%s: %w", task.GetIntent(), err)
	}
	if err := applyStreamChangeMarkers(fpm, options, changes); err != nil {
		return fmt.Errorf("%s: %w", task.GetIntent(), err)
	}
	return nil
}

// Extracts affected stream identities; shared by addition and provisional removal.
func streamChangesFromUNI(uniRequests []*uni.Request, marker string) (map[string]string, error) {
	if len(uniRequests) == 0 {
		return nil, fmt.Errorf("requires incoming UNI stream identities")
	}

	changes := make(map[string]string, len(uniRequests))
	for _, req := range uniRequests {
		id := req.GetTalker().GetStrId()
		if id == nil || id.GetMacAddress() == "" {
			return nil, fmt.Errorf("missing UNI stream identity")
		}
		key := requestadapter.StreamKey(id.GetMacAddress(), id.GetUniqueId())
		if _, exists := changes[key]; exists {
			return nil, fmt.Errorf("duplicate UNI stream %q", key)
		}
		changes[key] = marker
	}
	return changes, nil
}

// Applies interpreted changes independently of the intent. Other streams are unchanged.
func applyStreamChangeMarkers(
	fpm *forwarding_plane.ForwardingPlaneModel,
	options *requestadapter.RequestOptions,
	changes map[string]string,
) error {
	if options.Streams == nil {
		options.Streams = make(map[string]requestadapter.StreamOptions)
	}

	seen := make(map[string]bool, len(fpm.GetStreams()))
	for _, stream := range fpm.GetStreams() {
		if stream == nil || stream.GetDefinition() == nil ||
			stream.GetDefinition().GetStreamId() == nil ||
			stream.GetDefinition().GetStreamId().GetMacAddress() == "" {
			return fmt.Errorf("missing FPM stream ID")
		}

		id := stream.GetDefinition().GetStreamId()
		key := requestadapter.StreamKey(id.GetMacAddress(), id.GetUniqueId())
		if seen[key] {
			return fmt.Errorf("duplicate FPM stream %q", key)
		}
		seen[key] = true

		change := "none"
		if requested, exists := changes[key]; exists {
			change = requested
		}

		opt := options.Streams[key]
		if opt.Change != "" && opt.Change != change {
			return fmt.Errorf("conflicting change for stream %q", key)
		}
		opt.Change = change
		options.Streams[key] = opt
	}

	for id := range changes {
		if !seen[id] {
			return fmt.Errorf("stream %q not found in FPM", id)
		}
	}
	return nil
}
