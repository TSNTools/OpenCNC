package internalOptimizer

import (
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const successfulNoChangeCBSResponse = `{
	"schemaVersion":"1.3",
	"optimizer":{"id":"CBS","name":"CBS","version":"unversioned"},
	"optimizedAgainst":null,
	"status":"success",
	"solution":{"type":"configuration","representation":"partial","changes":{}},
	"outcome":{"feasibility":"feasible","optimality":"notProven","configurationChanged":false},
	"kpis":{},"warnings":[],"errors":[]
}`

// Build a genuine OpenCNC request from the already existing B10 fixture.
// This is a fixture test, not a live Manager or production-network test.
func originalRequestAndSnapshotForResponseTest(t *testing.T) ([]byte, *forwardingplane.ForwardingPlaneModel) {
	t.Helper()
	t.Setenv("OAAS_MECHANISM", "CBS")

	fixtureBytes, err := os.ReadFile("testdata/realistic_cnc_request.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		OptimizationTask json.RawMessage `json:"optimizationTask"`
		ForwardingPlane  json.RawMessage `json:"forwardingPlane"`
	}
	if err := json.Unmarshal(fixtureBytes, &fixture); err != nil {
		t.Fatal(err)
	}
	var plane map[string]any
	if err := json.Unmarshal(fixture.ForwardingPlane, &plane); err != nil {
		t.Fatal(err)
	}
	streams, ok := plane["streams"].([]any)
	if !ok {
		t.Fatal("fixture has no streams")
	}
	for _, entry := range streams {
		def, ok := entry.(map[string]any)["definition"].(map[string]any)
		if !ok {
			t.Fatal("invalid fixture definition")
		}
		if oldRank, ok := def["streamRank"].(map[string]any); ok {
			def["streamRank"] = oldRank["rank"]
		}
	}
	planeJSON, err := json.Marshal(plane)
	if err != nil {
		t.Fatal(err)
	}

	var task optimizationcontract.OptimizationTask
	var fpm forwardingplane.ForwardingPlaneModel
	if err := protojson.Unmarshal(fixture.OptimizationTask, &task); err != nil {
		t.Fatal(err)
	}
	if err := protojson.Unmarshal(planeJSON, &fpm); err != nil {
		t.Fatal(err)
	}
	requestJSON, err := buildOaaSRequest(&task, &fpm, nil, false)
	if err != nil {
		t.Fatalf("build fixture request: %v", err)
	}
	return requestJSON, &fpm
}

func saveResponseContextForTest(t *testing.T, jobID string, requestJSON []byte, original *forwardingplane.ForwardingPlaneModel) {
	t.Helper()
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

func TestResponseValidationUsesStoredRequestAndPreservedModel(t *testing.T) {
	useFakeSnapshotStore(t)
	requestJSON, fpm := originalRequestAndSnapshotForResponseTest(t)
	saveResponseContextForTest(t, "job-validated", requestJSON, fpm)

	originalCopy := proto.Clone(fpm)
	validationContext, err := loadPreservedJobData("job-validated")
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload([]byte(successfulNoChangeCBSResponse), validationContext)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := applyResponseForTest(validated)
	if err != nil || updated == nil || updated == validated.OriginalFPM || !proto.Equal(updated, originalCopy) {
		t.Fatalf("no-change result must return an unchanged independent model: %v", err)
	}
	if !proto.Equal(validated.OriginalFPM, originalCopy) || !proto.Equal(fpm, originalCopy) {
		t.Fatal("validation modified the original forwarding-plane model")
	}
}

// test that verifies a missing snapshot is rejected:
func TestResponseValidationRejectsMissingSnapshot(t *testing.T) {
	useFakeSnapshotStore(t)

	requestJSON, _ := originalRequestAndSnapshotForResponseTest(t)

	jobID := "job-missing-snapshot"

	if err := saveSubmittedRequest(jobID, requestJSON); err != nil {
		t.Fatal(err)
	}

	validationContext, err := loadPreservedJobData(jobID)
	if err == nil || validationContext != nil ||
		!strings.Contains(err.Error(), "preserved snapshot") {
		t.Fatalf("missing snapshot must be rejected, got %v", err)
	}
}

func TestResponseValidationRejectsInvalidSchema(t *testing.T) {
	useFakeSnapshotStore(t)
	requestJSON, fpm := originalRequestAndSnapshotForResponseTest(t)
	saveResponseContextForTest(t, "job-bad-response", requestJSON, fpm)

	invalid := strings.Replace(successfulNoChangeCBSResponse, `"schemaVersion":"1.3"`, `"schemaVersion":"2.0"`, 1)
	validationContext, err := loadPreservedJobData("job-bad-response")
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload([]byte(invalid), validationContext)
	if err == nil || validated != nil {
		t.Fatalf("schema-violating optimizer result must be rejected, got %v", err)
	}
}

func TestResponseStructuralValidationDoesNotRepeatCBSQueueSemantics(t *testing.T) {
	useFakeSnapshotStore(t)
	requestJSON, fpm := originalRequestAndSnapshotForResponseTest(t)
	saveResponseContextForTest(t, "job-queue-mismatch", requestJSON, fpm)

	var candidate map[string]any
	if err := json.Unmarshal([]byte(successfulNoChangeCBSResponse), &candidate); err != nil {
		t.Fatal(err)
	}
	candidate["solution"].(map[string]any)["changes"] = map[string]any{
		"configuration": map[string]any{
			"nodeConfigs": []any{map[string]any{
				"nodeId": "SW1",
				"portConfigs": []any{map[string]any{
					"portId": "s1-out",
					"queueConfigs": []any{map[string]any{
						"queueId": 3,
						"cbs": []any{map[string]any{
							"egressQueueId":     4, // deliberately wrong
							"adminIdleSlopeBps": 1000000,
						}},
					}},
				}},
			}},
		},
	}
	candidate["outcome"].(map[string]any)["configurationChanged"] = true
	responseJSON, err := json.Marshal(candidate)
	if err != nil {
		t.Fatal(err)
	}

	validationContext, err := loadPreservedJobData("job-queue-mismatch")
	if err != nil {
		t.Fatalf("load response validation context: %v", err)
	}
	validated, err := validateOptimizerPayload(responseJSON, validationContext)
	if err != nil || validated == nil {
		t.Fatalf("structurally valid response must not repeat Manager semantic checks: %v", err)
	}
	// CNC must still reject a CBS record that cannot map to its parent queue.
	// Native application safety is independent of Manager authorization.
	before := proto.Clone(validated.OriginalFPM)
	updated, err := applyResponseForTest(validated)
	if err == nil || updated != nil {
		t.Fatal("native application must reject the inconsistent queue update")
	}
	if !proto.Equal(validated.OriginalFPM, before) {
		t.Fatal("failed application modified the preserved original FPM")
	}
}

func TestResponseValidationRejectsMissingStoredContext(t *testing.T) {
	useFakeSnapshotStore(t)
	validationContext, err := loadPreservedJobData("missing-job")
	if err == nil || validationContext != nil || !strings.Contains(err.Error(), "original request") {
		t.Fatalf("missing request must prevent result validation, got %v", err)
	}
}

func TestManagerPollingAndResponseValidationWithMockHTTP(t *testing.T) {
	useFakeSnapshotStore(t)
	_, fpm := originalRequestAndSnapshotForResponseTest(t)
	task := integrationFixtureTask(t)
	before := proto.Clone(fpm)

	fullReply := `{"job":{"jobId":"job-mock-1","status":"COMPLETED"},"optimizerResult":` + successfulNoChangeCBSResponse + `}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/jobs":
			if r.Method != http.MethodPost {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"jobId":"job-mock-1","status":"QUEUED"}`))
		case "/api/v1/jobs/job-mock-1":
			_, _ = w.Write([]byte(`{"jobId":"job-mock-1","status":"COMPLETED"}`))
		case "/api/v1/jobs/job-mock-1/result":
			_, _ = w.Write([]byte(fullReply))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("OAAS_MANAGER_JOBS_URL", server.URL+"/api/v1/jobs")

	timings := &oaasTimingRecorder{}

	updated, err := executeJob(context.Background(), task, fpm, nil, timings, false)
	if err != nil {
		t.Fatalf("mock optimization job failed: %v", err)
	}
	if updated == nil || updated == fpm || !proto.Equal(updated, before) || !proto.Equal(fpm, before) {
		t.Fatal("validated no-op must return an unchanged copy of the preserved model")
	}
	expectedMetrics := []string{
		"oaas_request_build_ms",
		"oaas_shared_request_validation_ms",
		"oaas_fpm_snapshot_save_ms",
		"oaas_request_submission_ms",
		"oaas_ack_parse_ms",
		"oaas_job_bookkeeping_ms",
		"oaas_job_completion_wait_ms",
		"oaas_result_retrieval_ms",
		"oaas_client_result_body_bytes",
		"oaas_result_extraction_ms",
		"oaas_preserved_data_load_ms",
		"oaas_shared_response_validation_ms",
		"oaas_native_precheck_ms",
		"oaas_native_fpm_prepare_ms",
		"oaas_fpm_apply_ms",
	}

	if len(timings.samples) != len(expectedMetrics) {
		t.Fatalf("expected %d timing samples, got %d",
			len(expectedMetrics), len(timings.samples))
	}

	for i, name := range expectedMetrics {
		sample := timings.samples[i]
		if name == "oaas_client_result_body_bytes" {
			if sample.unit != "bytes" || sample.value != float64(len(fullReply)) {
				t.Fatalf("unexpected full reply size: got %v %s, want %d bytes", sample.value, sample.unit, len(fullReply))
			}
		} else if sample.unit != "ms" {
			t.Fatalf("unexpected timing unit for %s: %s", name, sample.unit)
		}

		if sample.name != name || sample.status != "success" {
			t.Fatalf("unexpected timing sample: %+v", sample)
		}
	}
}

func TestResponseFailureClassification(t *testing.T) {
	useFakeSnapshotStore(t)

	requestJSON, fpm := originalRequestAndSnapshotForResponseTest(t)

	jobID := "job-failure-classification"

	saveResponseContextForTest(t, jobID, requestJSON, fpm)

	tests := []struct {
		name                 string
		status               string
		schema               string
		includeError         bool
		wantError            bool
		wantOptimizerFailure bool
		wantSharedFailure    bool
	}{
		{
			name:   "successful response",
			status: "success",
			schema: "1.3",
		},
		{
			name:                 "no solution found",
			status:               "noSolutionFound",
			schema:               "1.3",
			wantError:            true,
			wantOptimizerFailure: true,
		},
		{
			name:                 "optimizer failed",
			status:               "failed",
			schema:               "1.3",
			includeError:         true,
			wantError:            true,
			wantOptimizerFailure: true,
		},
		{
			name:              "failed without error details",
			status:            "failed",
			schema:            "1.3",
			wantError:         true,
			wantSharedFailure: true,
		},
		{
			name:              "invalid schema version",
			status:            "noSolutionFound",
			schema:            "2.0",
			wantError:         true,
			wantSharedFailure: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var response map[string]any

			if err := json.Unmarshal(
				[]byte(successfulNoChangeCBSResponse),
				&response,
			); err != nil {
				t.Fatal(err)
			}

			response["schemaVersion"] = tc.schema
			response["status"] = tc.status

			if tc.status != "success" {
				response["solution"] = nil

				response["outcome"] = map[string]any{
					"feasibility":          "unknown",
					"optimality":           "notApplicable",
					"configurationChanged": false,
				}
			}

			if tc.includeError {
				response["errors"] = []any{
					map[string]any{
						"code":    "OPTIMIZATION_FAILED",
						"message": "Simulated optimizer failure",
					},
				}
			}

			payload, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}

			validationContext, err := loadPreservedJobData(jobID)
			if err != nil {
				t.Fatalf("load response validation context: %v", err)
			}
			validated, err := validateOptimizerPayload(payload, validationContext)

			if (err != nil) != tc.wantError {
				t.Fatalf("unexpected error: %v", err)
			}

			if errors.Is(err, errOptimizerUnsuccessful) != tc.wantOptimizerFailure {
				t.Fatalf("incorrect optimizer failure classification: %v", err)
			}
			if errors.Is(err, errSharedResponseValidation) != tc.wantSharedFailure {
				t.Fatalf("incorrect shared validation failure classification: %v", err)
			}

			if tc.wantError && validated != nil {
				t.Fatal("unsuccessful response must not be applicable")
			}

			if !tc.wantError && validated == nil {
				t.Fatal("expected validated result")
			}
		})
	}
}

func TestUnsuccessfulResponseDiagnostics(t *testing.T) {
	useFakeSnapshotStore(t)
	requestJSON, fpm := originalRequestAndSnapshotForResponseTest(t)
	jobID := "job-outcome-diagnostics"
	saveResponseContextForTest(t, jobID, requestJSON, fpm)
	validationContext, err := loadPreservedJobData(jobID)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name     string
		status   string
		outcome  string
		warnings string
		errors   string
		want     []string
		notWant  []string
	}{
		{
			name:     "reservation limitation is not proven infeasibility",
			status:   "noSolutionFound",
			outcome:  `{"feasibility":"unknown","optimality":"notProven","terminationReason":"completed","deadlineStatus":"unknown","configurationChanged":false,"details":{"private":"do-not-log"}}`,
			warnings: `[{"code":"CBS_RESERVATION_LIMIT","message":"do-not-log","path":"do-not-log"}]`,
			errors:   `[]`,
			want:     []string{"status: noSolutionFound", "reported feasibility: unknown", "termination reason: completed", "deadline status: unknown", "CBS_RESERVATION_LIMIT"},
			notWant:  []string{"infeasibilityProven", "do-not-log"},
		},
		{
			name:     "reported proven deadline infeasibility",
			status:   "noSolutionFound",
			outcome:  `{"feasibility":"infeasible","optimality":"notApplicable","terminationReason":"infeasibilityProven","deadlineStatus":"violated","configurationChanged":false}`,
			warnings: `[{"code":"DEADLINE_INFEASIBLE","message":"do-not-log"}]`,
			errors:   `[]`,
			want:     []string{"status: noSolutionFound", "reported feasibility: infeasible", "termination reason: infeasibilityProven", "deadline status: violated", "DEADLINE_INFEASIBLE"},
			notWant:  []string{"do-not-log"},
		},
		{
			name:     "reported technical failure",
			status:   "failed",
			outcome:  `{"feasibility":"unknown","optimality":"notApplicable","terminationReason":"error","configurationChanged":false}`,
			warnings: `[]`,
			errors:   `[{"code":"OPTIMIZATION_FAILED","message":"do-not-log","details":{"private":"do-not-log"}}]`,
			want:     []string{"status: failed", "reported feasibility: unknown", "termination reason: error", "OPTIMIZATION_FAILED"},
			notWant:  []string{"deadline status:", "do-not-log"},
		},
		{
			name:     "absent optional diagnostics are not invented",
			status:   "noSolutionFound",
			outcome:  `{"feasibility":"unknown","optimality":"notApplicable","configurationChanged":false}`,
			warnings: `[]`,
			errors:   `[]`,
			want:     []string{"status: noSolutionFound", "reported feasibility: unknown"},
			notWant:  []string{"termination reason:", "deadline status:", "warning codes:", "error codes:"},
		},
		{
			name:     "unsafe diagnostic identifier is omitted",
			status:   "noSolutionFound",
			outcome:  `{"feasibility":"unknown","optimality":"notApplicable","configurationChanged":false}`,
			warnings: `[{"code":"unsafe\nlog","message":"do-not-log"}]`,
			errors:   `[]`,
			want:     []string{"warning codes:", "<omitted>"},
			notWant:  []string{"unsafe", "do-not-log"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var response map[string]any
			if err := json.Unmarshal([]byte(successfulNoChangeCBSResponse), &response); err != nil {
				t.Fatal(err)
			}
			response["status"] = tc.status
			response["solution"] = nil
			response["outcome"] = json.RawMessage(tc.outcome)
			response["warnings"] = json.RawMessage(tc.warnings)
			response["errors"] = json.RawMessage(tc.errors)
			payload, err := json.Marshal(response)
			if err != nil {
				t.Fatal(err)
			}
			validated, err := validateOptimizerPayload(payload, validationContext)
			if validated != nil || !errors.Is(err, errOptimizerUnsuccessful) {
				t.Fatalf("expected unsuccessful response with no applicable changes: %v", err)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("missing diagnostic %q in %v", want, err)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(err.Error(), notWant) {
					t.Errorf("unexpected diagnostic %q in %v", notWant, err)
				}
			}
		})
	}
}

func TestOptimizerDiagnosticCodesAreBounded(t *testing.T) {
	diagnostics := make([]optimizerDiagnostic, 12)
	for i := range diagnostics {
		diagnostics[i].Code = "SAFE_CODE"
	}
	diagnostics[0].Code = strings.Repeat("A", 81)
	codes := optimizerDiagnosticCodes(diagnostics)
	if len(codes) != 11 || codes[0] != "<omitted>" || codes[10] != "<more>" {
		t.Fatalf("expected bounded diagnostic identifiers: %q", codes)
	}
}
