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

func submitJob(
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
		return nil, "", fmt.Errorf("request conversion: %w", err)
	}

	started = time.Now()
	err = requestadapter.ValidateOptimizerRequest(requestJSON)
	timings.recordStageTiming("oaas_request_validation_ms", started, err == nil)
	if err != nil {
		return nil, "", fmt.Errorf("request validation: %w", err)
	}

	// Preserve the native FPM before submission; it is never reconstructed.
	started = time.Now()
	snapshotID, err := saveNativeFPM(fpm)
	timings.recordStageTiming("oaas_snapshot_ms", started, err == nil)
	if err != nil {
		return nil, "", fmt.Errorf("snapshot storage: %w", err)
	}

	started = time.Now()
	response, err := submitOaaSRequest(ctx, requestJSON)
	timings.recordStageTiming("oaas_submission_ms", started, err == nil)
	if err != nil {
		return nil, snapshotID, fmt.Errorf("Manager submission: %w", err)
	}

	started = time.Now()
	receipt, err := parseManagerJobReceipt(response)
	timings.recordStageTiming("oaas_ack_parse_ms", started, err == nil)
	if err != nil {
		return nil, snapshotID, err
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
		return nil, snapshotID, fmt.Errorf("job snapshot mapping: %w", err)
	}

	// Store the exact JSON submitted to the Manager for later validation.
	if err := saveSubmittedRequest(receipt.JobID, requestJSON); err != nil {
		timings.recordStageTiming("oaas_job_bookkeeping_ms", started, false)
		return nil, snapshotID, fmt.Errorf("job request mapping: %w", err)
	}
	timings.recordStageTiming("oaas_job_bookkeeping_ms", started, true)
	return receipt, snapshotID, nil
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
	receipt, _, err := submitJob(
		ctx, task, fpm, deviceModels, timings,
		usePredefinedRoutes, uniRequests...,
	)
	if err != nil {
		return nil, fmt.Errorf("Optimization job submission to manager failed: %w", err)
	}

	// Initialize Manager communication.
	managerCtx, cancel := context.WithTimeout(ctx, managerPollTimeout)
	defer cancel() // to ensures that the context is cancelled even if executeJob() returns early because of an error.

	client := &http.Client{Timeout: managerGetTimeout}

	// Wait for job completion.
	started := time.Now()
	err = waitForManagerJobCompletion(
		managerCtx, client, receipt.JobID,
	)
	timings.recordStageTiming("oaas_wait_ms", started, err == nil)
	if err != nil {
		return nil, fmt.Errorf("Manager job completion failed: %w", err)
	}

	// Retrieve the completed Manager result.
	started = time.Now()
	body, err := fetchManagerJobResult(
		managerCtx, client, receipt.JobID,
	)
	timings.recordStageTiming(
		"oaas_result_retrieve_ms", started, err == nil,
	)
	if err != nil {
		return nil, fmt.Errorf("Manager result retrieval failed: %w", err)
	}

	// Optionally capture the raw Manager response.
	if os.Getenv("OAAS_CAPTURE_INPUTS") == "1" {
		captureManagerResponse(body, receipt.JobID)
	}

	// Parse the Manager response.
	started = time.Now()
	resultJSON, err := parseCompletedManagerResult(
		body, receipt.JobID,
	)
	timings.recordStageTiming(
		"oaas_result_parse_ms", started, err == nil,
	)

	cancel()

	if err != nil {
		return nil, fmt.Errorf("Manager result parsing failed: %w", err)
	}
	if err != nil {
		return nil, fmt.Errorf(
			"optimization result retrieval failed: %w", err,
		)
	}

	started = time.Now()
	validationContext, err := loadPreservedJobData(receipt.JobID)
	timings.recordStageTiming(
		"oaas_response_context_ms", started, err == nil,
	)
	if err != nil {
		return nil, fmt.Errorf("load response validation context: %w", err)
	}

	started = time.Now()
	validated, err := validateOptimizerPayload(
		resultJSON, validationContext,
	)
	timings.recordStageTiming(
		"oaas_response_validation_ms", started, err == nil,
	)
	if err != nil {
		return nil, fmt.Errorf("validate optimization result: %w", err)
	}

	// Extract the validated response changes.
	changes, err := extractResponseChanges(validated.OptimizerResult)
	if err != nil {
		return nil, err
	}

	// Perform CNC-specific validation.
	started = time.Now()

	err = validateNativeChanges(validated.OriginalFPM, changes)

	timings.recordStageTiming(
		"oaas_native_validation_ms", started, err == nil,
	)

	if err != nil {
		return nil, err
	}

	// Prepare native changes on a preserved copy.
	started = time.Now()

	updated, err := cloneFPM(validated.OriginalFPM)
	if err != nil {
		timings.recordStageTiming("oaas_native_prepare_ms", started, false)
		return nil, err
	}

	prepared, err := prepareNativeChanges(updated, changes)

	timings.recordStageTiming(
		"oaas_native_prepare_ms", started, err == nil,
	)

	if err != nil {
		return nil, err
	}

	// Apply the prepared native changes.
	started = time.Now()

	applyPreparedChanges(updated, prepared)

	timings.recordStageTiming(
		"oaas_fpm_apply_ms", started, true,
	)

	return updated, nil
}
