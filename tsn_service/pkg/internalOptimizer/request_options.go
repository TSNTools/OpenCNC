package internalOptimizer

import (
	"fmt"
	"os"
	"strings"

	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
)

func buildRequestOptions() (requestadapter.RequestOptions, error) {
	mechanism := strings.TrimSpace(os.Getenv("OAAS_MECHANISM"))

	if mechanism == "" {
		return requestadapter.RequestOptions{},
			fmt.Errorf("OAAS_MECHANISM is required")
	}

	return requestadapter.RequestOptions{
		Mechanisms: []requestadapter.MechanismSelection{
			{
				Name: mechanism,
			},
		},
	}, nil
}
