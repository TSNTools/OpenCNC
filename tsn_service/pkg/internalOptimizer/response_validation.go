// Retrieves the saved request and FPM by job ID
// and validates the optimizer response using the shared validator.
package internalOptimizer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	tsncontracts "github.com/Kashaf14/tsn-optimization-contracts"
)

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
func validateRetrievedOptimizerPayload(jobID string, optimizerJSON []byte) (*validatedOptimizationResult, error) {
	originalRequestJSON, err := loadJobRequest(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation original request: %w", err)
	}
	original, err := loadSnapshotForJob(jobID)
	if err != nil {
		return nil, fmt.Errorf("response validation preserved snapshot: %w", err)
	}
	baselineJSON, err := contractBaselineForJob(originalRequestJSON, original)
	if err != nil {
		return nil, fmt.Errorf("response validation baseline: %w", err)
	}

	report, err := tsncontracts.ValidateOptimizerResponseWithContextJSON(
		optimizerJSON, originalRequestJSON, baselineJSON, jobID, jobID,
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
	if result.Status != "success" {
		return nil, fmt.Errorf("optimizer result is not successful (status: %s)", result.Status)
	}
	return &validatedOptimizationResult{
		Original:        original,
		OptimizerResult: append(json.RawMessage(nil), optimizerJSON...),
		Validation:      report,
	}, nil
}

// It validates but DOES NOT apply optimizer changes or return an updated FPM.
func waitAndValidateOptimizationResult(ctx context.Context, jobID string) (*validatedOptimizationResult, error) {
	return waitAndValidateOptimizationResultWithTimings(ctx, jobID, nil)
}

func waitAndValidateOptimizationResultWithTimings(ctx context.Context, jobID string, timings *oaasTimingRecorder) (*validatedOptimizationResult, error) {
	resultJSON, err := waitForCompletedManagerResultWithTimings(ctx, jobID, timings)
	if err != nil {
		return nil, fmt.Errorf("retrieve completed Manager result: %w", err)
	}
	started := time.Now()
	validated, err := validateRetrievedOptimizerPayload(jobID, resultJSON)
	timings.record("oaas_response_validation_ms", started, err == nil)
	return validated, err
}
