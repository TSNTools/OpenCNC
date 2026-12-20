// handles the entire request submission
package internalOptimizer

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"OpenCNC/common/structures/devicemodelregistry"
	"OpenCNC/common/structures/uni"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"
)

func handleOptimizationRequest(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
	timings *oaasTimingRecorder,
	usePredefinedRoutes bool,
	uniRequests ...*uni.Request,
) (*ManagerJobReceipt, string, error) {
	started := time.Now()

	requestJSON, err := buildOaaSRequest(
		task, fpm, deviceModels,
		usePredefinedRoutes,
		uniRequests...,
	)
	timings.recordStageTiming("oaas_request_build_ms", started, err == nil)
	if err != nil {
		return nil, "", fmt.Errorf("could not build the optimization request from the CNC network and task data: %w", err)
	}

	started = time.Now()
	err = requestadapter.ValidateOptimizerRequest(requestJSON)
	timings.recordStageTiming("oaas_shared_request_validation_ms", started, err == nil)
	if err != nil {
		return nil, "", fmt.Errorf("optimization request failed shared contract validation; the request was not submitted: %w", err)
	}

	started = time.Now()
	snapshotID, err := saveNativeFPM(fpm)
	timings.recordStageTiming("oaas_fpm_snapshot_save_ms", started, err == nil)
	if err != nil {
		return nil, "", fmt.Errorf("could not save the original forwarding-plane model before submitting the request: %w", err)
	}

	started = time.Now()
	response, err := submitOaaSRequest(ctx, requestJSON)
	timings.recordStageTiming("oaas_request_submission_ms", started, err == nil)
	if err != nil {
		return nil, snapshotID, fmt.Errorf("could not submit the optimization request to the Manager or receive its acknowledgment: %w", err)
	}

	started = time.Now()
	receipt, err := parseManagerJobReceipt(response)
	timings.recordStageTiming("oaas_ack_parse_ms", started, err == nil)
	if err != nil {
		return nil, snapshotID, fmt.Errorf("could not read the Manager job acknowledgment; check whether the Manager created a job before retrying: %w", err)
	}
	if timings != nil {
		timings.jobID = receipt.JobID
	}

	if os.Getenv("OAAS_CAPTURE_INPUTS") == "1" {
		fmt.Printf(
			"[OAAS-CAPTURE] Manager receipt: taskID=%s jobID=%s status=%s\n",
			task.GetTaskId(),
			receipt.JobID,
			receipt.Status,
		)
	}

	started = time.Now()
	if err := linkJobToNativeFPM(receipt.JobID, snapshotID); err != nil {
		timings.recordStageTiming("oaas_job_bookkeeping_ms", started, false)
		return nil, snapshotID, fmt.Errorf("Manager accepted job %q, but the CNC could not link it to the saved forwarding-plane model: %w", receipt.JobID, err)
	}

	// Store the exact JSON submitted to the Manager for later validation.
	if err := saveSubmittedRequest(receipt.JobID, requestJSON); err != nil {
		timings.recordStageTiming("oaas_job_bookkeeping_ms", started, false)
		return nil, snapshotID, fmt.Errorf("Manager accepted job %q, but the CNC could not save the submitted request for later result validation: %w", receipt.JobID, err)
	}

	timings.recordStageTiming("oaas_job_bookkeeping_ms", started, true)

	return receipt, snapshotID, nil
}

func handleOptimizationResultRetrieval(
	ctx context.Context,
	client *http.Client,
	jobID string,
	timings *oaasTimingRecorder,
) ([]byte, error) {

	started := time.Now()

	body, err := fetchManagerJobResult(ctx, client, jobID)

	timings.recordStageTiming(
		"oaas_result_retrieval_ms", started, err == nil,
	)
	if err != nil {
		return nil, fmt.Errorf("result retrieval: %w", err)
	}
	timings.recordBodySize("oaas_client_result_body_bytes", len(body))

	if os.Getenv("OAAS_CAPTURE_INPUTS") == "1" {
		captureManagerResponse(body, jobID)
	}

	started = time.Now()

	resultJSON, err := parseCompletedManagerResult(body, jobID)

	timings.recordStageTiming(
		"oaas_result_extraction_ms", started, err == nil,
	)
	if err != nil {
		return nil, fmt.Errorf("result parsing: %w", err)
	}

	return resultJSON, nil
}

func validateOptimizationResult(
	jobID string,
	resultJSON []byte,
	timings *oaasTimingRecorder,
) (*validatedOptimizationResult, error) {

	started := time.Now()

	validationContext, err := loadPreservedJobData(jobID)

	timings.recordStageTiming(
		"oaas_preserved_data_load_ms", started, err == nil,
	)
	if err != nil {
		return nil, err
	}

	started = time.Now()

	validated, err := validateOptimizerPayload(
		resultJSON, validationContext,
	)

	timings.recordStageTiming(
		"oaas_shared_response_validation_ms", started, err == nil,
	)
	if err != nil {
		return nil, err
	}

	return validated, nil
}

func validateAndPrepareNativeFPMChanges(
	validated *validatedOptimizationResult,
	timings *oaasTimingRecorder,
) (*forwardingplane.ForwardingPlaneModel, *preparedNativeChanges, error) {

	// Extract changes and perform preliminary native checks.
	started := time.Now()

	changes, err := extractResponseChanges(validated.OptimizerResult)
	if err != nil {
		timings.recordStageTiming(
			"oaas_native_precheck_ms", started, false,
		)
		return nil, nil, err
	}

	err = validateNativeChanges(validated.OriginalFPM, changes)

	timings.recordStageTiming(
		"oaas_native_precheck_ms", started, err == nil,
	)
	if err != nil {
		return nil, nil, err
	}

	// Clone the preserved FPM and prepare native changes.
	started = time.Now()

	updated, err := cloneFPM(validated.OriginalFPM)
	if err != nil {
		timings.recordStageTiming(
			"oaas_native_fpm_prepare_ms", started, false,
		)
		return nil, nil, err
	}

	prepared, err := prepareNativeChanges(updated, changes)

	timings.recordStageTiming(
		"oaas_native_fpm_prepare_ms", started, err == nil,
	)
	if err != nil {
		return nil, nil, err
	}

	return updated, prepared, nil
}
func executeJob(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
	timings *oaasTimingRecorder,
	usePredefinedRoutes bool,
	uniRequests ...*uni.Request,
) (*forwardingplane.ForwardingPlaneModel, error) {

	// Stage 1: Submit job.
	receipt, _, err := handleOptimizationRequest(
		ctx, task, fpm, deviceModels, timings,
		usePredefinedRoutes, uniRequests...,
	)
	if err != nil {
		return nil, fmt.Errorf("stage 1 - could not prepare or submit the optimization request (task %q): %w", task.GetTaskId(), err)
	}

	managerCtx, cancel := context.WithTimeout(ctx, managerPollTimeout)
	defer cancel()

	client := &http.Client{Timeout: managerGetTimeout}

	// Stage 2: Wait for job completion.
	started := time.Now()

	err = waitForManagerJobCompletion(
		managerCtx, client, receipt.JobID,
	)
	timings.recordStageTiming("oaas_job_completion_wait_ms", started, err == nil)

	if err != nil {
		return nil, fmt.Errorf("stage 2 - could not confirm that the Manager job completed (job %q): %w", receipt.JobID, err)
	}

	// Stage 3: Retrieve result.
	resultJSON, err := handleOptimizationResultRetrieval(
		managerCtx, client, receipt.JobID, timings,
	)
	cancel()

	if err != nil {
		return nil, fmt.Errorf("stage 3 - could not retrieve the completed optimization result (job %q): %w", receipt.JobID, err)
	}

	// Stage 4: Shared validation.
	validated, err := validateOptimizationResult(
		receipt.JobID, resultJSON, timings,
	)
	if err != nil {
		return nil, fmt.Errorf("stage 4 - could not load the saved job data or validate the optimization result (job %q): %w", receipt.JobID, err)
	}

	// Stage 5: Native validation and preparation.
	updated, prepared, err := validateAndPrepareNativeFPMChanges(
		validated, timings,
	)
	if err != nil {
		return nil, fmt.Errorf("stage 5 - could not prepare the result for the CNC forwarding-plane model (job %q): %w", receipt.JobID, err)
	}

	// Stage 6: Apply prepared changes.
	started = time.Now()

	applyNativeFPMChanges(updated, prepared)

	timings.recordStageTiming("oaas_fpm_apply_ms", started, true)

	return updated, nil
}
