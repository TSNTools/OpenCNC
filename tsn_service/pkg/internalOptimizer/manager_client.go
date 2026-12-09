package internalOptimizer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

// submitOaaSRequest submits an optimization job.
// HTTP 202 indicates acceptance, not successful optimization.
// Job completion is handled separately.
func submitOaaSRequest(ctx context.Context, requestJSON []byte) ([]byte, error) {
	url := os.Getenv("OAAS_MANAGER_JOBS_URL")
	if url == "" {
		return nil, fmt.Errorf("OAAS_MANAGER_JOBS_URL is not configured")
	}

	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, url, bytes.NewReader(requestJSON),
	)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("OaaS Manager request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusAccepted {
		return nil, fmt.Errorf("OaaS Manager returned HTTP %d: %s",
			resp.StatusCode, body)
	}

	return body, nil
}

type ManagerJobReceipt struct {
	Status string `json:"status"`
	JobID  string `json:"jobId"`
}

func parseManagerJobReceipt(data []byte) (*ManagerJobReceipt, error) {
	var receipt ManagerJobReceipt

	if err := json.Unmarshal(data, &receipt); err != nil {
		return nil, fmt.Errorf("invalid Manager response: %w", err)
	}

	if strings.TrimSpace(receipt.JobID) == "" {
		return nil, fmt.Errorf("Manager response missing jobId")
	}

	if strings.TrimSpace(receipt.Status) == "" {
		return nil, fmt.Errorf("Manager response missing status")
	}

	return &receipt, nil
}

const (
	managerPollInterval     = 500 * time.Millisecond
	managerPollTimeout      = 60 * time.Second
	managerGetTimeout       = 10 * time.Second
	managerMaxResponseBytes = 32 << 20
)

var managerSafeJobID = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// managerJobEndpoint constructs a URL beneath OAAS_MANAGER_JOBS_URL, which
// already identifies the Manager's /api/v1/jobs collection. A job ID must
// never be allowed to change the requested URL path.
func managerJobEndpoint(jobID string, result bool) (string, error) {
	if !managerSafeJobID.MatchString(jobID) {
		return "", fmt.Errorf("invalid Manager job ID")
	}
	base := strings.TrimSpace(os.Getenv("OAAS_MANAGER_JOBS_URL"))
	if base == "" {
		return "", fmt.Errorf("OAAS_MANAGER_JOBS_URL is not configured")
	}
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("OAAS_MANAGER_JOBS_URL must be a plain HTTP(S) jobs collection URL")
	}
	if result {
		return url.JoinPath(base, jobID, "result")
	}
	return url.JoinPath(base, jobID)
}

// managerGetJSON retrieves a bounded JSON response without logging raw
// Manager payloads. Failures are reported explicitly rather than treated as
// completed optimization.
func managerGetJSON(ctx context.Context, client *http.Client, endpoint string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("create Manager GET request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("Manager GET request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Manager GET returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, managerMaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read Manager response: %w", err)
	}
	if len(body) > managerMaxResponseBytes {
		return nil, fmt.Errorf("Manager response exceeds %d bytes", managerMaxResponseBytes)
	}
	return body, nil
}

// accepts the flat status form used for job receipts
// and, if present, the nested job form used in Manager result envelopes.
// In both cases the returned jobId must equal the trusted submitted job ID.
func parseManagerJobStatus(data []byte, expectedJobID string) (string, error) {
	var status struct {
		JobID  string `json:"jobId"`
		Status string `json:"status"`
		Job    *struct {
			JobID  string `json:"jobId"`
			Status string `json:"status"`
		} `json:"job"`
	}
	if err := json.Unmarshal(data, &status); err != nil {
		return "", fmt.Errorf("invalid Manager status JSON: %w", err)
	}
	if status.Job != nil {
		if status.JobID != "" && status.JobID != status.Job.JobID {
			return "", fmt.Errorf("conflicting Manager job IDs in status response")
		}
		if status.Status != "" && status.Status != status.Job.Status {
			return "", fmt.Errorf("conflicting Manager statuses in status response")
		}
		status.JobID = status.Job.JobID
		status.Status = status.Job.Status
	}
	if expectedJobID == "" || status.JobID != expectedJobID {
		return "", fmt.Errorf("Manager status job ID missing or mismatched")
	}
	if strings.TrimSpace(status.Status) == "" {
		return "", fmt.Errorf("Manager status response is missing status")
	}
	return status.Status, nil
}

func fetchManagerJobStatus(ctx context.Context, client *http.Client, jobID string) (string, error) {
	endpoint, err := managerJobEndpoint(jobID, false)
	if err != nil {
		return "", err
	}
	body, err := managerGetJSON(ctx, client, endpoint)
	if err != nil {
		return "", err
	}
	return parseManagerJobStatus(body, jobID)
}

func fetchCompletedManagerJobResultWithTimings(ctx context.Context, client *http.Client, jobID string, timings *oaasTimingRecorder) (json.RawMessage, error) {
	started := time.Now()
	endpoint, err := managerJobEndpoint(jobID, true)
	if err != nil {
		timings.recordStageTiming("oaas_result_retrieve_ms", started, false)
		return nil, err
	}
	body, err := managerGetJSON(ctx, client, endpoint)
	timings.recordStageTiming("oaas_result_retrieve_ms", started, err == nil)
	if err != nil {
		return nil, err
	}

	if os.Getenv("OAAS_CAPTURE_INPUTS") == "1" {
		capture, captureErr := os.CreateTemp(
			"", "oaas-manager-response-*.json",
		)

		if captureErr != nil {
			fmt.Printf(
				"[OAAS-CAPTURE] Manager response capture failed: %v\n",
				captureErr,
			)
		} else {
			_, writeErr := capture.Write(body)
			closeErr := capture.Close()

			if writeErr != nil || closeErr != nil {
				_ = os.Remove(capture.Name())
				fmt.Printf(
					"[OAAS-CAPTURE] Manager response capture failed: "+
						"write=%v close=%v\n",
					writeErr, closeErr,
				)
			} else {
				fmt.Printf(
					"[OAAS-CAPTURE] Manager response JSON saved in %s jobID=%s\n",
					capture.Name(), jobID,
				)
			}
		}
	}
	// This parser checks the job ID and completed status before extracting
	// optimizerResult. Parsing is timed separately from HTTP retrieval.
	started = time.Now()
	result, err := parseCompletedManagerResult(body, jobID)
	timings.recordStageTiming("oaas_result_parse_ms", started, err == nil)
	return result, err
}

// Wait for a COMPLETED Manager status, then retrieve the result separately.
func waitForCompletedManagerResult(ctx context.Context, jobID string) (json.RawMessage, error) {
	return waitForCompletedManagerResultWithTimings(ctx, jobID, nil)
}

func waitForCompletedManagerResultWithTimings(ctx context.Context, jobID string, timings *oaasTimingRecorder) (json.RawMessage, error) {
	started := time.Now()
	waitFinished := false
	defer func() {
		if !waitFinished {
			timings.recordStageTiming("oaas_wait_ms", started, false)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, managerPollTimeout)
	defer cancel()
	client := &http.Client{Timeout: managerGetTimeout}

	for {
		status, err := fetchManagerJobStatus(ctx, client, jobID)
		if err != nil {
			return nil, fmt.Errorf("Manager job status: %w", err)
		}
		switch status {
		case "COMPLETED":
			timings.recordStageTiming("oaas_wait_ms", started, true)
			waitFinished = true
			return fetchCompletedManagerJobResultWithTimings(ctx, client, jobID, timings)
		case "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "EXPIRED":
			return nil, fmt.Errorf("Manager job %s ended with status %s", jobID, status)
		}

		timer := time.NewTimer(managerPollInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil, fmt.Errorf("Manager job %s did not complete: %w", jobID, ctx.Err())
		case <-timer.C:
		}
	}
}

// holds only the fields needed to extract a completed job's
// optimizer response. It is a Manager envelope, not an OptimizerResponse v1.3.
// Extraction does not validate the optimizer response or authorize application.
type ManagerJobResult struct {
	Job struct {
		JobID  string `json:"jobId"`
		Status string `json:"status"`
	} `json:"job"`
	OptimizerResult json.RawMessage `json:"optimizerResult"`
}

// extracts the raw optimizer payload only after
// checking the trusted Manager job identifier and completed state.
// The caller MUST subsequently apply shared structural/semantic validation
// against the original request and preserved forwarding-plane model.
func parseCompletedManagerResult(data []byte, expectedJobID string) (json.RawMessage, error) {
	if strings.TrimSpace(expectedJobID) == "" {
		return nil, fmt.Errorf("expected Manager job ID is required")
	}

	var result ManagerJobResult
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("invalid Manager job result JSON: %w", err)
	}
	if strings.TrimSpace(result.Job.JobID) == "" || result.Job.JobID != expectedJobID {
		return nil, fmt.Errorf("Manager job ID is missing or does not match the submitted job")
	}
	if result.Job.Status != "COMPLETED" {
		return nil, fmt.Errorf("Manager job %s is not completed (status: %s)", expectedJobID, result.Job.Status)
	}
	payload := bytes.TrimSpace(result.OptimizerResult)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) || payload[0] != '{' {
		return nil, fmt.Errorf("completed Manager job is missing an optimizer result object")
	}

	return append(json.RawMessage(nil), payload...), nil
}
