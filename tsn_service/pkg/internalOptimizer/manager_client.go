// communication with the OaaS Manager,
// including HTTP requests, job status polling, response retrieval and Manager-specific response parsing.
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

// submitOaaSRequest submits an optimization job. HTTP 202 indicates acceptance, not successful optimization. kob completion is handled separately.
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

// only generates a valid manager endpoint URL. does not send any HTTP requests.
func buildManagerJobURL(jobID string, result bool) (string, error) {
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

func sendManagerGetRequest(ctx context.Context, client *http.Client, endpoint string) ([]byte, error) {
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
	endpoint, err := buildManagerJobURL(jobID, false)
	if err != nil {
		return "", err
	}
	body, err := sendManagerGetRequest(ctx, client, endpoint)
	if err != nil {
		return "", err
	}
	return parseManagerJobStatus(body, jobID)
}

func fetchManagerJobResult(
	ctx context.Context,
	client *http.Client,
	jobID string,
) ([]byte, error) {

	endpoint, err := buildManagerJobURL(jobID, true)
	if err != nil {
		return nil, err
	}

	return sendManagerGetRequest(ctx, client, endpoint)
}

func waitForManagerJobCompletion(
	ctx context.Context,
	client *http.Client,
	jobID string,
) error {

	for {
		status, err := fetchManagerJobStatus(ctx, client, jobID)
		if err != nil {
			return fmt.Errorf("Manager job status: %w", err)
		}

		switch status {
		case "COMPLETED":
			return nil

		case "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "EXPIRED":
			return fmt.Errorf(
				"Manager job %s ended with status %s",
				jobID, status,
			)
		}

		timer := time.NewTimer(managerPollInterval)

		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf(
				"Manager job %s did not complete: %w",
				jobID, ctx.Err(),
			)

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
