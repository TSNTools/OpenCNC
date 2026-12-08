package internalOptimizer

import (
	"fmt"
	"os"
	"strings"

	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

const defaultMaxBestEffortFrameSizeBytes = 1542

func buildRequestOptions(
	fpm *forwardingplane.ForwardingPlaneModel,
) (requestadapter.RequestOptions, error) {
	mechanism := strings.TrimSpace(os.Getenv("OAAS_MECHANISM"))

	if mechanism == "" {
		return requestadapter.RequestOptions{},
			fmt.Errorf("OAAS_MECHANISM is required")
	}
	selection := requestadapter.MechanismSelection{
		Name: mechanism,
	}
	// Assumed maximum Best Effort frame size for CBS blocking analysis.
	// Includes Ethernet framing overhead; not a measured network parameter.
	if mechanism == "CBS" {
		selection.Constraints = map[string]any{
			"maxBestEffortFrameSizeBytes": defaultMaxBestEffortFrameSizeBytes,
		}
	}

	options := requestadapter.RequestOptions{
		Mechanisms: []requestadapter.MechanismSelection{
			selection,
		},
	}

	if os.Getenv("OAAS_FULL_FLOW") == "true" &&
		os.Getenv("OAAS_PREDEFINED_ROUTES_FILE") != "" {

		options.Streams = make(map[string]requestadapter.StreamOptions)

		for _, s := range fpm.GetStreams() {
			id := s.GetDefinition().GetStreamId()

			if id == nil || len(s.GetConfiguration().GetPath()) == 0 {
				return requestadapter.RequestOptions{},
					fmt.Errorf("missing stream identity or predefined path")
			}

			key := requestadapter.StreamKey(
				id.GetMacAddress(),
				id.GetUniqueId(),
			)

			opt := options.Streams[key]
			opt.Routing = "fixed"
			options.Streams[key] = opt
		}
	}

	return options, nil
}
