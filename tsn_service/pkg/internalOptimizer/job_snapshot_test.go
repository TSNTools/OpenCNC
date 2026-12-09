package internalOptimizer

import (
	"OpenCNC/common/structures/topology_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"bytes"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

// Consolidated from job_snapshot_test.go
// verifies Manager job ID → snapshot ID mapping.

func TestJobSnapshotMapping(t *testing.T) {
	useFakeSnapshotStore(t)

	original := &forwardingplane.ForwardingPlaneModel{
		Configuration: &topology_config.TopologyConfig{
			ConfigId: "original-config",
		},
	}

	// Step 1: Preserve original CNC model.
	snapshotID, err := saveNativeFPM(original)
	if err != nil {
		t.Fatal(err)
	}

	// Step 2: Associate it with Manager's job ID.
	jobID := "job-test-123"

	if err := linkJobToNativeFPM(jobID, snapshotID); err != nil {
		t.Fatal(err)
	}

	// Step 3: Retrieve original model using job ID.
	restored, err := loadNativeFPMForJob(jobID)
	if err != nil {
		t.Fatal(err)
	}

	if !proto.Equal(original, restored) {
		t.Fatal("restored model does not match original")
	}

	// Step 4: Unknown jobs must not retrieve a snapshot.
	if _, err := loadNativeFPMForJob("unknown-job"); err == nil {
		t.Fatal("expected error for unknown job")
	}
}

// Consolidated from job_request_test.go
func TestJobRequestRoundTripPreservesExactBytes(t *testing.T) {
	useFakeSnapshotStore(t)
	requestJSON := []byte(`{ "schemaVersion":"1.4", "forwardingPlane":{"topology":{"nodes":[]}} }`)
	original := append([]byte(nil), requestJSON...)
	if err := saveSubmittedRequest("job-test-123", requestJSON); err != nil {
		t.Fatal(err)
	}
	// Mutating the caller's buffer must not change the stored request.
	requestJSON[0] = 'x'
	loaded, err := loadSubmittedRequest("job-test-123")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(loaded, original) {
		t.Fatalf("stored request differs from submitted bytes: %s", loaded)
	}
	// Mutating the returned buffer must not modify the stored request either.
	loaded[0] = 'x'
	loadedAgain, err := loadSubmittedRequest("job-test-123")
	if err != nil || !bytes.Equal(loadedAgain, original) {
		t.Fatalf("stored request was not preserved: %v", err)
	}
}

func TestJobRequestRejectsMissingOrInvalidContext(t *testing.T) {
	useFakeSnapshotStore(t)
	cases := []struct {
		name string
		job  string
		body string
	}{
		{"missing job", "", `{"schemaVersion":"1.4","forwardingPlane":{}}`},
		{"malformed JSON", "job-1", `{`},
		{"wrong version", "job-1", `{"schemaVersion":"1.3","forwardingPlane":{}}`},
		{"missing forwarding plane", "job-1", `{"schemaVersion":"1.4"}`},
		{"null forwarding plane", "job-1", `{"schemaVersion":"1.4","forwardingPlane":null}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := saveSubmittedRequest(tc.job, []byte(tc.body)); err == nil {
				t.Fatal("expected request storage to reject missing or invalid context")
			}
		})
	}
	if _, err := loadSubmittedRequest("unknown-job"); err == nil || !strings.Contains(err.Error(), "load original request") {
		t.Fatalf("unknown job must fail closed, got: %v", err)
	}
}

// Test multiple job associations
func TestMultipleJobContextAssociations(t *testing.T) {
	useFakeSnapshotStore(t)

	for _, jobID := range []string{"job-1", "job-2"} {
		original := &forwardingplane.ForwardingPlaneModel{
			Configuration: &topology_config.TopologyConfig{
				ConfigId: jobID,
			},
		}

		requestJSON := []byte(`{
            "schemaVersion":"1.4",
            "forwardingPlane":{"configuration":{
                "configId":"` + jobID + `"
            }}
        }`)

		snapshotID, err := saveNativeFPM(original)
		if err != nil {
			t.Fatal(err)
		}

		if err := linkJobToNativeFPM(jobID, snapshotID); err != nil {
			t.Fatal(err)
		}

		if err := saveSubmittedRequest(jobID, requestJSON); err != nil {
			t.Fatal(err)
		}
	}

	for _, jobID := range []string{"job-1", "job-2"} {
		restored, err := loadNativeFPMForJob(jobID)
		if err != nil {
			t.Fatal(err)
		}

		if restored.GetConfiguration().GetConfigId() != jobID {
			t.Fatalf("incorrect snapshot for job %s", jobID)
		}

		requestJSON, err := loadSubmittedRequest(jobID)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Contains(requestJSON, []byte(`"`+jobID+`"`)) {
			t.Fatalf("incorrect request for job %s", jobID)
		}
	}
}
