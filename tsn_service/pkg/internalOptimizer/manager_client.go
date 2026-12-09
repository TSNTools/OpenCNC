// communication with the OaaS Manager,
// including HTTP requests, job status polling, response retrieval and Manager-specific response parsing.
package internalOptimizer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"syscall"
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
		return nil, &managerCommunicationError{"could not create the Manager submission request; check OAAS_MANAGER_JOBS_URL", err}
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, describeManagerCommunicationError("OaaS Manager request failed while submitting the job", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, describeManagerCommunicationError("could not read the Manager job acknowledgment", err)
	}

	if resp.StatusCode != http.StatusAccepted {
		return nil, managerSubmissionHTTPError(resp.StatusCode, body)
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
		return nil, fmt.Errorf("invalid Manager response: could not read the job acknowledgment as JSON: %w", err)
	}

	if strings.TrimSpace(receipt.JobID) == "" {
		return nil, fmt.Errorf("Manager response missing jobId; the submitted job cannot be tracked")
	}

	if strings.TrimSpace(receipt.Status) == "" {
		return nil, fmt.Errorf("Manager response missing status; the job state is unknown")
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
		return "", fmt.Errorf("invalid Manager job ID; use only letters, numbers, underscores or hyphens")
	}
	base := strings.TrimSpace(os.Getenv("OAAS_MANAGER_JOBS_URL"))
	if base == "" {
		return "", fmt.Errorf("OAAS_MANAGER_JOBS_URL is not configured")
	}
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("OAAS_MANAGER_JOBS_URL must be an HTTP or HTTPS jobs collection URL without credentials, query parameters or a fragment")
	}
	if result {
		return url.JoinPath(base, jobID, "result")
	}
	return url.JoinPath(base, jobID)
}

func sendManagerGetRequest(ctx context.Context, client *http.Client, endpoint string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &managerCommunicationError{"could not create the Manager GET request; check OAAS_MANAGER_JOBS_URL", err}
	}
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, describeManagerCommunicationError("Manager GET request failed", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Manager GET returned HTTP %d (%s); expected HTTP 200 OK", resp.StatusCode, http.StatusText(resp.StatusCode))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, managerMaxResponseBytes+1))
	if err != nil {
		return nil, describeManagerCommunicationError("could not read the Manager response", err)
	}
	if len(body) > managerMaxResponseBytes {
		return nil, fmt.Errorf("Manager response exceeds the allowed size of %d bytes; the response cannot be processed", managerMaxResponseBytes)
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
		return "", fmt.Errorf("invalid Manager status JSON; could not read the current job state: %w", err)
	}
	if status.Job != nil {
		if status.JobID != "" && status.JobID != status.Job.JobID {
			return "", fmt.Errorf("Manager status response contains two different job IDs; the correct job cannot be identified")
		}
		if status.Status != "" && status.Status != status.Job.Status {
			return "", fmt.Errorf("Manager status response contains two different statuses; the current job state is ambiguous")
		}
		status.JobID = status.Job.JobID
		status.Status = status.Job.Status
	}
	if expectedJobID == "" || status.JobID != expectedJobID {
		return "", fmt.Errorf("Manager status job ID is missing or does not match submitted job %q", expectedJobID)
	}
	if strings.TrimSpace(status.Status) == "" {
		return "", fmt.Errorf("Manager status response is missing status; job completion cannot be determined")
	}
	return status.Status, nil
}

func fetchManagerJobStatus(ctx context.Context, client *http.Client, jobID string) (string, error) {
	endpoint, err := buildManagerJobURL(jobID, false)
	if err != nil {
		return "", fmt.Errorf("could not build the status URL for job %q: %w", jobID, err)
	}
	body, err := sendManagerGetRequest(ctx, client, endpoint)
	if err != nil {
		return "", fmt.Errorf("could not fetch the status of job %q: %w", jobID, err)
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
		return nil, fmt.Errorf("could not build the result URL for job %q: %w", jobID, err)
	}

	body, err := sendManagerGetRequest(ctx, client, endpoint)
	if err != nil {
		return nil, fmt.Errorf("could not fetch the result of job %q: %w", jobID, err)
	}
	return body, nil
}

func waitForManagerJobCompletion(
	ctx context.Context,
	client *http.Client,
	jobID string,
) error {

	for {
		status, err := fetchManagerJobStatus(ctx, client, jobID)
		if err != nil {
			return fmt.Errorf("could not check whether the Manager job has completed: %w", err)
		}

		switch status {
		case "COMPLETED":
			return nil

		case "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "EXPIRED":
			return fmt.Errorf(
				"Manager job %q ended with status %s; no completed result will be retrieved",
				jobID, status,
			)
		}

		timer := time.NewTimer(managerPollInterval)

		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf(
				"Manager job %q did not complete before the wait ended: %w",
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
		return nil, fmt.Errorf("expected Manager job ID is required to identify the correct optimization result")
	}

	var result ManagerJobResult
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("invalid Manager job result JSON; could not read the completed job response: %w", err)
	}
	if strings.TrimSpace(result.Job.JobID) == "" || result.Job.JobID != expectedJobID {
		return nil, fmt.Errorf("Manager result job ID is missing or does not match submitted job %q", expectedJobID)
	}
	if result.Job.Status != "COMPLETED" {
		return nil, fmt.Errorf("Manager job %q is not completed (status: %s); its result cannot be applied", expectedJobID, managerStatusLabel(result.Job.Status))
	}
	payload := bytes.TrimSpace(result.OptimizerResult)
	if len(payload) == 0 || bytes.Equal(payload, []byte("null")) || payload[0] != '{' {
		return nil, fmt.Errorf("completed Manager job is missing an optimizer result object (optimizerResult must be a JSON object)")
	}

	return append(json.RawMessage(nil), payload...), nil
}

// Keep the original cause available to errors.Is/errors.As without printing
// URLs, network addresses or other transport details in the error message.
type managerCommunicationError struct {
	message string
	cause   error
}

func (e *managerCommunicationError) Error() string { return e.message }
func (e *managerCommunicationError) Unwrap() error { return e.cause }

func describeManagerCommunicationError(operation string, err error) error {
	reason := "communication failed; check the Manager service and network connection"
	var networkErr net.Error
	switch {
	case errors.Is(err, context.Canceled):
		reason = "the request was canceled"
	case errors.Is(err, context.DeadlineExceeded):
		reason = "the request timed out (deadline exceeded)"
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "the connection was refused; check that the Manager is running"
	case errors.As(err, &networkErr) && networkErr.Timeout():
		reason = "the connection timed out"
	case errors.Is(err, io.ErrUnexpectedEOF):
		reason = "the response ended before all data was received"
	}
	return &managerCommunicationError{operation + ": " + reason, err}
}

// Only expose a recognized error code, never the raw response body.
func managerSubmissionHTTPError(status int, body []byte) error {
	var response struct {
		Detail struct {
			Code string `json:"code"`
		} `json:"detail"`
	}
	if json.Unmarshal(body, &response) == nil && response.Detail.Code == "INVALID_OPTIMIZER_REQUEST" {
		return fmt.Errorf("Manager returned HTTP %d (%s): the optimization request was rejected as invalid (INVALID_OPTIMIZER_REQUEST)", status, http.StatusText(status))
	}
	return fmt.Errorf("Manager returned HTTP %d (%s); expected HTTP 202 Accepted for job submission", status, http.StatusText(status))
}

// Only include known job states in errors; unexpected values may contain arbitrary text.
func managerStatusLabel(status string) string {
	switch status {
	case "QUEUED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "CANCELED", "TIMED_OUT", "EXPIRED":
		return status
	case "":
		return "missing"
	default:
		return "unrecognized"
	}
}
