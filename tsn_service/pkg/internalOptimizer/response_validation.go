// Retrieves the saved request and FPM by job ID
// and validates the optimizer response using the shared validator.
package internalOptimizer

import (
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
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

type responseValidationContext struct {
	JobID       string
	OriginalFPM *forwardingplane.ForwardingPlaneModel
	RequestJSON []byte
}

// validatedOptimizationResult is intentionally private to internalOptimizer.
// The preserved native model is not mutated during retrieval or validation.
// Any subsequent configuration merge must clone Original first.
type validatedOptimizationResult struct {
	OriginalFPM     *forwardingplane.ForwardingPlaneModel
	OptimizerResult json.RawMessage
	Validation      *tsncontracts.ResponseValidationReport
}

// what the optimizer was originally asked to optimize.
func loadPreservedJobData(jobID string) (*responseValidationContext, error) {
	requestJSON, err := loadSubmittedRequest(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation original request: %w", err)
	}

	originalFPM, err := loadNativeFPMForJob(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation preserved snapshot: %w", err)
	}

	if originalFPM == nil {
		return nil, fmt.Errorf(
			"preserved native forwarding-plane model is required",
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
		return nil, fmt.Errorf("decode submitted request: %w", err)
	}

	if request.SchemaVersion != "1.4" {
		return nil, fmt.Errorf("unsupported request schema version")
	}

	submittedFPMJSON := bytes.TrimSpace(request.ForwardingPlane)

	if len(submittedFPMJSON) == 0 || submittedFPMJSON[0] != '{' {
		return nil, fmt.Errorf("submitted request is missing a valid forwarding-plane object")
	}

	return append([]byte(nil), request.ForwardingPlane...), nil
}

func validateOptimizerPayload(
	optimizerJSON []byte,
	validationContext *responseValidationContext,
) (*validatedOptimizationResult, error) {

	if validationContext == nil {
		return nil, fmt.Errorf("response validation context is required")
	}

	submittedFPMJSON, err := extractSubmittedForwardingPlane(
		validationContext.RequestJSON,
	)
	if err != nil {
		return nil, err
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
			"%w: %w", errSharedResponseValidation, err,
		)
	}

	if report == nil {
		return nil, fmt.Errorf("shared optimizer response validation returned no report")
	}

	var result struct {
		Status string `json:"status"`
	}

	if err := json.Unmarshal(optimizerJSON, &result); err != nil {
		return nil, fmt.Errorf("decode validated optimizer result status: %w", err)
	}

	switch result.Status {
	case "success":
		// Continue with the validated result.

	case "noSolutionFound", "failed":
		return nil, fmt.Errorf(
			"%w (status: %s)",
			errOptimizerUnsuccessful,
			result.Status,
		)

	default:
		return nil, fmt.Errorf(
			"unexpected optimizer result status: %s",
			result.Status,
		)
	}

	return &validatedOptimizationResult{
		OriginalFPM:     validationContext.OriginalFPM,
		OptimizerResult: append(json.RawMessage(nil), optimizerJSON...),
		Validation:      report,
	}, nil
}
