// handles the entire request submission
package internalOptimizer

import (
	"context"
	"fmt"
	"os"
	"time"

	"OpenCNC/common/observability"
	"OpenCNC/common/structures/devicemodelregistry"
	"OpenCNC/common/structures/uni"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"
)

func submitOptimizationJob(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
) (*ManagerJobReceipt, string, error) {
	return submitOptimizationJobWithObservability(ctx, nil, task, fpm, deviceModels)
}

func submitOptimizationJobWithObservability(
	ctx context.Context,
	obs *observability.Client,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
) (*ManagerJobReceipt, string, error) {
	timings := newOAASTimingRecorder(obs)
	defer timings.publishTimingsAsync()
	return submitJob(ctx, task, fpm, deviceModels, timings)
}

func submitJob(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
	timings *oaasTimingRecorder,
	uniRequests ...*uni.Request,
) (*ManagerJobReceipt, string, error) {
	started := time.Now()
	requestJSON, err := buildOaaSRequestWithDeviceModels(task, fpm, deviceModels, uniRequests...)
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
	snapshotID, err := saveOptimizationSnapshot(fpm)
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
	if err := saveJobSnapshotLink(receipt.JobID, snapshotID); err != nil {
		timings.recordStageTiming("oaas_job_bookkeeping_ms", started, false)
		return nil, snapshotID, fmt.Errorf("job snapshot mapping: %w", err)
	}

	// Store the exact JSON submitted to the Manager for later validation.
	if err := saveJobRequest(receipt.JobID, requestJSON); err != nil {
		timings.recordStageTiming("oaas_job_bookkeeping_ms", started, false)
		return nil, snapshotID, fmt.Errorf("job request mapping: %w", err)
	}
	timings.recordStageTiming("oaas_job_bookkeeping_ms", started, true)
	return receipt, snapshotID, nil
}

// orchestrates the approved CNC integration boundary:
func executeOptimizationJob(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
) (*forwardingplane.ForwardingPlaneModel, error) {
	return executeOptimizationJobWithObservability(ctx, nil, task, fpm, deviceModels)
}

func executeOptimizationJobWithObservability(
	ctx context.Context,
	obs *observability.Client,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
) (*forwardingplane.ForwardingPlaneModel, error) {
	timings := newOAASTimingRecorder(obs)
	defer timings.publishTimingsAsync()
	return executeJob(ctx, task, fpm, deviceModels, timings)
}

func executeJob(
	ctx context.Context,
	task *optimizer.OptimizationTask,
	fpm *forwardingplane.ForwardingPlaneModel,
	deviceModels map[string]*devicemodelregistry.DeviceModel,
	timings *oaasTimingRecorder,
	uniRequests ...*uni.Request,
) (*forwardingplane.ForwardingPlaneModel, error) {
	receipt, _, err := submitJob(
		ctx, task, fpm, deviceModels, timings, uniRequests...,
	)
	if err != nil {
		return nil, fmt.Errorf("submit optimization job: %w", err)
	}

	resultJSON, err := waitForCompletedManagerResult(
		ctx, receipt.JobID, timings,
	)
	if err != nil {
		return nil, fmt.Errorf("retrieve optimization result: %w", err)
	}

	started := time.Now()
	validationContext, err := loadResponseValidationContext(receipt.JobID)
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

	started = time.Now()
	updated, err := applyValidatedOptimizerResponse(validated)
	timings.recordStageTiming("oaas_fpm_apply_ms", started, err == nil)
	if err != nil {
		return nil, fmt.Errorf("apply validated optimization result: %w", err)
	}

	return updated, nil
}
