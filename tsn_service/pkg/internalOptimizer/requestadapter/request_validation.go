package requestadapter

import (
	"fmt"

	tsncontracts "github.com/Kashaf14/OaaS-contracts-and-validation"
)

// validates the constructed request using the shared optimization contract.
func ValidateOptimizerRequest(requestJSON []byte) error {
	if err := tsncontracts.ValidateCNCRequestJSON(requestJSON); err != nil {
		return fmt.Errorf("Contract v1.4 validation failed: %w", err)
	}

	return nil
}
