// Retrieves the saved request and FPM by job ID
// and validates the optimizer response structure and status.
package internalOptimizer

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	tsncontracts "github.com/Kashaf14/OaaS-contracts-and-validation"
)

var errSharedResponseValidation = errors.New(
	"shared response validation failed",
)
var errOptimizerUnsuccessful = errors.New("optimizer result is not successful")

// Read only the diagnostic fields needed by CNC after shared validation.
type optimizerDiagnostic struct {
	Code string `json:"code"`
}

type optimizerResponseSummary struct {
	Status  string `json:"status"`
	Outcome struct {
		Feasibility       string `json:"feasibility"`
		TerminationReason string `json:"terminationReason"`
		DeadlineStatus    string `json:"deadlineStatus"`
	} `json:"outcome"`
	Warnings []optimizerDiagnostic `json:"warnings"`
	Errors   []optimizerDiagnostic `json:"errors"`
}

// Limit logged identifiers; never include remote messages, paths or details.
func optimizerDiagnosticCodes(diagnostics []optimizerDiagnostic) []string {
	const maxCodes = 10
	codes := make([]string, 0, maxCodes)
	for _, diagnostic := range diagnostics {
		if len(codes) == maxCodes {
			codes = append(codes, "<more>")
			break
		}
		code := diagnostic.Code
		if code == "" || len(code) > 80 || strings.ContainsFunc(code, func(r rune) bool {
			return !(r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' ||
				r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.')
		}) {
			code = "<omitted>"
		}
		codes = append(codes, code)
	}
	return codes
}

func (result optimizerResponseSummary) diagnostics() string {
	fields := []string{"reported feasibility: " + result.Outcome.Feasibility}
	if result.Outcome.TerminationReason != "" {
		fields = append(fields, "termination reason: "+result.Outcome.TerminationReason)
	}
	if result.Outcome.DeadlineStatus != "" {
		fields = append(fields, "deadline status: "+result.Outcome.DeadlineStatus)
	}
	if len(result.Warnings) > 0 {
		fields = append(fields, fmt.Sprintf("warning codes: %q", optimizerDiagnosticCodes(result.Warnings)))
	}
	if len(result.Errors) > 0 {
		fields = append(fields, fmt.Sprintf("error codes: %q", optimizerDiagnosticCodes(result.Errors)))
	}
	return strings.Join(fields, "; ")
}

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

	var result optimizerResponseSummary

	if err := json.Unmarshal(optimizerJSON, &result); err != nil {
		return nil, fmt.Errorf("could not read the validated optimizer result summary for job %q: %w", validationContext.JobID, err)
	}

	switch result.Status {
	case "success":
		// Continue with the validated result.

	case "noSolutionFound":
		return nil, fmt.Errorf(
			"%w for job %q (status: noSolutionFound; %s); the optimizer did not find a solution, so no optimized changes will be applied",
			errOptimizerUnsuccessful, validationContext.JobID, result.diagnostics(),
		)

	case "failed":
		return nil, fmt.Errorf(
			"%w for job %q (status: failed; %s); the optimizer reported a failure, so no optimized changes will be applied",
			errOptimizerUnsuccessful, validationContext.JobID, result.diagnostics(),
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
