// Retrieves the saved request and FPM by job ID
// and validates the optimizer response using the shared validator.
package internalOptimizer

import (
	"bytes"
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

func extractSubmittedForwardingPlane(
	requestJSON []byte,
) ([]byte, error) {

	var request struct {
		SchemaVersion   string          `json:"schemaVersion"`
		ForwardingPlane json.RawMessage `json:"forwardingPlane"`
	}

	if err := json.Unmarshal(requestJSON, &request); err != nil {
		return nil, fmt.Errorf("could not read the saved optimization request as JSON: %w", err)
	}

	if request.SchemaVersion != "1.4" {
		return nil, fmt.Errorf("unsupported request schema version; expected OptimizerRequest version 1.4")
	}

	submittedFPMJSON := bytes.TrimSpace(request.ForwardingPlane)

	if len(submittedFPMJSON) == 0 || submittedFPMJSON[0] != '{' {
		return nil, fmt.Errorf("submitted request is missing a valid forwarding-plane object (forwardingPlane must be a JSON object); the response cannot be checked against the original network")
	}

	return append([]byte(nil), request.ForwardingPlane...), nil
}

func validateOptimizerPayload(
	optimizerJSON []byte,
	validationContext *responseValidationContext,
) (*validatedOptimizationResult, error) {

	if validationContext == nil {
		return nil, fmt.Errorf("response validation context is required; load the original request and forwarding-plane model before validating the result")
	}

	submittedFPMJSON, err := extractSubmittedForwardingPlane(
		validationContext.RequestJSON,
	)
	if err != nil {
		return nil, fmt.Errorf("could not extract the original network from the saved request for job %q: %w", validationContext.JobID, err)
	}
	report, err := tsncontracts.ValidateOptimizerResponseWithContextJSON(
		optimizerJSON,
		validationContext.RequestJSON,
		submittedFPMJSON,
		validationContext.JobID,
		validationContext.JobID,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"%w for job %q; the optimizer result will not be applied: %w",
			errSharedResponseValidation, validationContext.JobID, err,
		)
	}

	if report == nil {
		return nil, fmt.Errorf("shared optimizer response validation returned no report for job %q; the result cannot be accepted", validationContext.JobID)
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
		Validation:      report,
	}, nil
}
