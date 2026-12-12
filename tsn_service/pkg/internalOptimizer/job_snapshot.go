// Manages the preserved optimization inputs associated with each Manager job.
package internalOptimizer

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"github.com/google/uuid"
)

const jobSnapshotPrefix = "optimizations.jobs."

// Generate the common storage key for a Manager job.
func generateJobKey(jobID string) (string, error) {
	if strings.TrimSpace(jobID) == "" {
		return "", fmt.Errorf("job ID is required")
	}

	encoded := base64.RawURLEncoding.EncodeToString([]byte(jobID))
	return jobSnapshotPrefix + encoded, nil
}

// Generate the storage key for the submitted request.
func jobRequestKey(jobID string) (string, error) {
	key, err := generateJobKey(jobID)
	if err != nil {
		return "", err
	}

	return key + ".request", nil
}

func linkJobToNativeFPM(jobID, snapshotID string) error {
	key, err := generateJobKey(jobID)
	if err != nil {
		return err
	}

	id, err := uuid.Parse(snapshotID)
	if err != nil || id.String() != snapshotID {
		return fmt.Errorf("invalid snapshot ID; expected a canonical UUID")
	}

	return describeStoreError("save job-to-snapshot link", snapshotWrite([]byte(snapshotID), key))
}

func loadNativeFPMForJob(
	jobID string,
) (*forwardingplane.ForwardingPlaneModel, error) {

	key, err := generateJobKey(jobID)
	if err != nil {
		return nil, err
	}

	data, err := snapshotRead(key)
	if err != nil {
		return nil, fmt.Errorf(
			"find native FPM for job %q: %w", jobID, describeStoreError("load job-to-snapshot link", err),
		)
	}

	return loadNativeFPM(string(data))
}

func saveSubmittedRequest(jobID string, requestJSON []byte) error {
	key, err := jobRequestKey(jobID)
	if err != nil {
		return err
	}

	var request map[string]json.RawMessage
	if err := json.Unmarshal(requestJSON, &request); err != nil || request == nil {
		return fmt.Errorf("cannot store invalid original request JSON")
	}

	if string(request["schemaVersion"]) != `"1.4"` ||
		len(request["forwardingPlane"]) == 0 ||
		string(request["forwardingPlane"]) == "null" {
		return fmt.Errorf("cannot store request without v1.4 forwarding-plane context")
	}

	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)

	if _, err := writer.Write(requestJSON); err != nil {
		return fmt.Errorf("compress original request: %w", err)
	}

	if err := writer.Close(); err != nil {
		return fmt.Errorf("finalize compressed request: %w", err)
	}

	if err := snapshotWrite(compressed.Bytes(), key); err != nil {
		return describeStoreError("save original request for Manager job", err)
	}

	return nil
}

func loadSubmittedRequest(jobID string) ([]byte, error) {
	key, err := jobRequestKey(jobID)
	if err != nil {
		return nil, err
	}

	requestJSON, err := snapshotRead(key)
	if err != nil {
		return nil, describeStoreError("load original request for Manager job", err)
	}

	// Decompress gzip data while supporting legacy uncompressed requests.
	if bytes.HasPrefix(requestJSON, []byte{0x1f, 0x8b}) {
		reader, err := gzip.NewReader(bytes.NewReader(requestJSON))
		if err != nil {
			return nil, fmt.Errorf("open compressed request: %w", err)
		}
		defer reader.Close()

		requestJSON, err = io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("decompress original request: %w", err)
		}
	}

	var request map[string]json.RawMessage
	if err := json.Unmarshal(requestJSON, &request); err != nil || request == nil ||
		string(request["schemaVersion"]) != `"1.4"` ||
		len(request["forwardingPlane"]) == 0 ||
		string(request["forwardingPlane"]) == "null" {
		return nil, fmt.Errorf("stored original request is missing or invalid")
	}

	return append([]byte(nil), requestJSON...), nil
}
