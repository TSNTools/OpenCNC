// Retrieves the saved request and FPM by job ID
// and validates the optimizer response using the shared validator.
package internalOptimizer

import (
	"encoding/json"
	"errors"
	"fmt"

	tsncontracts "github.com/Kashaf14/tsn-optimization-contracts"
)

var errSharedResponseValidation = errors.New(
	"shared response validation failed",
)
var errOptimizerUnsuccessful = errors.New("optimizer result is not successful")

// what the optimizer was originally asked to optimize.
func loadPreservedJobData(jobID string) (*responseValidationContext, error) {
	requestJSON, err := loadSubmittedRequest(jobID)
	if err != nil {
		return nil, fmt.Errorf("could not load the original request saved for job %q; response validation cannot continue: %w", jobID, err)
	}

	originalFPM, err := loadNativeFPMForJob(jobID)
	if err != nil {
		return nil, fmt.Errorf("could not load the preserved snapshot (original forwarding-plane model) for job %q: %w", jobID, err)
	}

	if originalFPM == nil {
		return nil, fmt.Errorf(
			"the preserved native forwarding-plane model for job %q is missing; there is no original model to update",
			jobID,
		)
	}

	return &responseValidationContext{
		JobID:       jobID,
		OriginalFPM: originalFPM,
		RequestJSON: requestJSON,
	}, nil
}

func validateOptimizerPayload(
	optimizerJSON []byte,
	validationContext *responseValidationContext,
) (*validatedOptimizationResult, error) {

	if validationContext == nil {
		return nil, fmt.Errorf("response validation context is required; load the original request and forwarding-plane model before validating the result")
	}

	err := tsncontracts.ValidateCommonResponseJSON(optimizerJSON)
	if err != nil {
		return nil, fmt.Errorf(
			"%w for job %q; the optimizer result will not be applied: %w",
			errSharedResponseValidation, validationContext.JobID, err,
		)
	}

	var result struct {
		Status string `json:"status"`
	}

	if err := json.Unmarshal(optimizerJSON, &result); err != nil {
		return nil, fmt.Errorf("could not read the validated optimizer result status for job %q: %w", validationContext.JobID, err)
	}

	switch result.Status {
	case "success":
		// Continue with the validated result.

	case "noSolutionFound":
		return nil, fmt.Errorf(
			"%w for job %q (status: noSolutionFound); the optimizer did not find a solution, so no optimized changes will be applied",
			errOptimizerUnsuccessful, validationContext.JobID,
		)

	case "failed":
		return nil, fmt.Errorf(
			"%w for job %q (status: failed); the optimizer reported a failure, so no optimized changes will be applied",
			errOptimizerUnsuccessful, validationContext.JobID,
		)

	default:
		return nil, fmt.Errorf(
			"unexpected optimizer result status for job %q; expected success, noSolutionFound or failed",
			validationContext.JobID,
		)
	}

	return &validatedOptimizationResult{
		OriginalFPM:     validationContext.OriginalFPM,
		OptimizerResult: append(json.RawMessage(nil), optimizerJSON...),
	}, nil
}
