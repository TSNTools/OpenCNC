// Retrieves the saved request and FPM by job ID
// and validates the optimizer response using the shared validator.
package internalOptimizer

import (
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	tsncontracts "github.com/Kashaf14/tsn-optimization-contracts"
)

var errOptimizerUnsuccessful = errors.New("optimizer result is not successful")

type responseValidationContext struct {
	JobID        string
	Original     *forwardingplane.ForwardingPlaneModel
	RequestJSON  []byte
	BaselineJSON []byte
}

// validatedOptimizationResult is intentionally private to internalOptimizer.
// The preserved native model is not mutated during retrieval or validation.
// Any subsequent configuration merge must clone Original first.
type validatedOptimizationResult struct {
	Original        *forwardingplane.ForwardingPlaneModel
	OptimizerResult json.RawMessage
	Validation      *tsncontracts.ResponseValidationReport
}

// Extract the baseline from the exact submitted request.
// The original FPM is associated with the request through
// the Manager job ID. Snapshot storage is assumed trusted.
func contractBaselineForJob(
	requestJSON []byte,
	original *forwardingplane.ForwardingPlaneModel,
) ([]byte, error) {
	if original == nil {
		return nil, fmt.Errorf(
			"preserved native forwarding-plane model is required",
		)
	}

	var request struct {
		SchemaVersion   string          `json:"schemaVersion"`
		ForwardingPlane json.RawMessage `json:"forwardingPlane"`
	}

	if err := json.Unmarshal(requestJSON, &request); err != nil {
		return nil, fmt.Errorf("decode saved original request: %w", err)
	}

	baseline := bytes.TrimSpace(request.ForwardingPlane)

	if request.SchemaVersion != "1.4" ||
		len(baseline) == 0 || baseline[0] != '{' {
		return nil, fmt.Errorf(
			"saved request is missing its v1.4 forwarding-plane context",
		)
	}

	return append([]byte(nil), request.ForwardingPlane...), nil
}

// validateRetrievedOptimizerPayload requires an optimizerResult obtained from
// waitForCompletedManagerResult, which checks the trusted job ID in BOTH
// the status and result envelopes before returning the optimizer payload.
// Passing the same jobID twice to the shared validator is safe only because
// that independent Manager correlation has already succeeded at this boundary.
func validateRetrievedOptimizerPayload(
	jobID string,
	optimizerJSON []byte,
) (*validatedOptimizationResult, error) {

	validationContext, err := loadResponseValidationContext(jobID)
	if err != nil {
		return nil, err
	}

	return validateOptimizerPayload(optimizerJSON, validationContext)
}

// It validates but DOES NOT apply optimizer changes or return an updated FPM.
func waitAndValidateOptimizationResult(ctx context.Context, jobID string) (*validatedOptimizationResult, error) {
	return waitAndValidateOptimizationResultWithTimings(ctx, jobID, nil)
}

func waitAndValidateOptimizationResultWithTimings(
	ctx context.Context,
	jobID string,
	timings *oaasTimingRecorder,
) (*validatedOptimizationResult, error) {

	resultJSON, err := waitForCompletedManagerResultWithTimings(
		ctx, jobID, timings,
	)
	if err != nil {
		return nil, fmt.Errorf("retrieve completed Manager result: %w", err)
	}

	// Load the saved response validation context.
	started := time.Now()
	validationContext, err := loadResponseValidationContext(jobID)
	timings.recordStageTiming("oaas_response_context_ms", started, err == nil)
	if err != nil {
		return nil, err
	}

	// Validate the optimizer response.
	started = time.Now()
	validated, err := validateOptimizerPayload(
		resultJSON, validationContext,
	)
	timings.recordStageTiming("oaas_response_validation_ms", started, err == nil)

	return validated, err
}

func loadResponseValidationContext(jobID string) (*responseValidationContext, error) {
	requestJSON, err := loadJobRequest(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation original request: %w", err)
	}

	original, err := loadSnapshotForJob(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation preserved snapshot: %w", err)
	}

	baselineJSON, err := contractBaselineForJob(requestJSON, original)
	if err != nil {
		return nil, fmt.Errorf("response validation baseline: %w", err)
	}

	return &responseValidationContext{
		JobID:        jobID,
		Original:     original,
		RequestJSON:  requestJSON,
		BaselineJSON: baselineJSON,
	}, nil
}
func validateOptimizerPayload(
	optimizerJSON []byte,
	validationContext *responseValidationContext,
) (*validatedOptimizationResult, error) {

	if validationContext == nil {
		return nil, fmt.Errorf("response validation context is required")
	}

	report, err := tsncontracts.ValidateOptimizerResponseWithContextJSON(
		optimizerJSON,
		validationContext.RequestJSON,
		validationContext.BaselineJSON,
		validationContext.JobID,
		validationContext.JobID,
	)
	if err != nil {
		return nil, fmt.Errorf("shared optimizer response validation: %w", err)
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
		Original:        validationContext.Original,
		OptimizerResult: append(json.RawMessage(nil), optimizerJSON...),
		Validation:      report,
	}, nil
}
