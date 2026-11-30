package internalOptimizer

import (
	"fmt"
	"os"
	"strings"

	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
)

const defaultMaxBestEffortFrameSizeBytes = 1542

func buildRequestOptions() (requestadapter.RequestOptions, error) {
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

	return requestadapter.RequestOptions{
		Mechanisms: []requestadapter.MechanismSelection{
			selection,
		},
	}, nil
}
