# OpenCNC OaaS — KPI reference for the workload generator

**Date:** 9 December 2026  
**Repository / branch:** `TSNTools/OpenCNC` / `OaaS-kashaf`  
**Source revision:** [`2333c4bc`](https://github.com/TSNTools/OpenCNC/commit/2333c4bc230a9c2c7836e7e5d11de0fc15d320a6)  
**KPI revision:** [`fe3c4b9`](https://github.com/TSNTools/OpenCNC/commit/fe3c4b98fe4d95febd0a5e6f1eaf8eb38d430621). Subsequent reviewed changes do not rename metrics or move timing boundaries.  
**Scope:** CNC internal optimizer only. All 16 KPIs are elapsed durations in milliseconds (`ms`), emitted as floating-point GAUGE metrics.

## 1. Current names and meanings

Use exact current names. The last column is a migration aid for older collectors; — means unchanged.

| # | Current metric name | Meaning / measured operation | Previous name, if changed |
|---:|---|---|---|
| 1 | `oaas_cnc_data_ms` | Create the native forwarding-plane model (FPM), optionally prepare predefined routes, and retrieve device models. Excludes input debug capture. | — |
| 2 | `oaas_request_build_ms` | Convert CNC task and network data into standardized optimization request JSON, including adapter preparation. | — |
| 3 | `oaas_shared_request_validation_ms` | Validate the generated request through the shared contract validator. | `oaas_request_validation_ms` |
| 4 | `oaas_fpm_snapshot_save_ms` | Serialize and save the native FPM snapshot before submission, including storage latency. | `oaas_snapshot_ms` |
| 5 | `oaas_request_submission_ms` | Send HTTP POST to the Manager and receive/read its HTTP 202 acceptance response. Excludes acknowledgment parsing. | `oaas_submission_ms` |
| 6 | `oaas_ack_parse_ms` | Parse Manager acknowledgment JSON and check that job ID and status are present. | — |
| 7 | `oaas_job_bookkeeping_ms` | Save the job-to-snapshot link and exact submitted request JSON, including storage latency. | — |
| 8 | `oaas_job_completion_wait_ms` | Poll the Manager until completion is observed or waiting fails. Includes remaining Manager/optimizer work, status requests and polling delays. | `oaas_wait_ms` |
| 9 | `oaas_result_retrieval_ms` | Fetch completed job result via HTTP GET, including body reading. Excludes debug capture and result extraction. | `oaas_result_retrieve_ms` |
| 10 | `oaas_result_extraction_ms` | Parse Manager result envelope, check job identity/completed status and extract raw optimizer result JSON. | `oaas_result_parse_ms` |
| 11 | `oaas_preserved_data_load_ms` | Reload exact submitted request and saved native FPM via job-to-snapshot link, including storage and deserialization. | `oaas_response_context_ms` (earlier revision) |
| 12 | `oaas_shared_response_validation_ms` | Extract submitted FPM context, invoke shared response validation, check optimizer result status and assemble validated result. | `oaas_response_validation_ms` (earlier revision) |
| 13 | `oaas_native_precheck_ms` | Extract response changes and check native FPM/topology presence and supported change categories. | `oaas_native_validation_ms` |
| 14 | `oaas_native_fpm_prepare_ms` | Deep-copy preserved FPM; decode, validate, convert and prepare native stream/topology changes; check conflicting stream updates. | `oaas_native_prepare_ms` |
| 15 | `oaas_fpm_apply_ms` | Assign prepared stream and topology configurations to the cloned FPM. Excludes cloning, preparation and physical device configuration. | — |
| 16 | `oaas_cnc_end_to_end_ms` | Total elapsed time from entry into StartOptimization() to deferred timing recording. Includes executed stages, intervening work, external waits and optional fallback/debug work. Excludes asynchronous KPI publication and downstream CNC operations. | `oaas_cnc_total_ms` |

## 2. Collection and correlation

| Property / attribute | Meaning |
|---|---|
| Type / unit | GAUGE / `ms`; retain floating-point precision. |
| `run_id` | Unique identifier per instrumented CNC optimization call. Group CNC samples by this value. |
| `job_id` | Manager job identifier, included when acknowledgment has been parsed successfully. May be absent on early failures. Correlate with Manager-side records if available. |
| `stage_status` | `success` or `failed`, indicating the stage outcome. For the total KPI, success means normal successful optimized-FPM return. |
| `build_status` | Additional attribute on `oaas_request_build_ms` only; duplicates that stage's `stage_status`. |
| Timestamp | Stage completion time, not Kafka receipt time. |

Samples are buffered during the call and published asynchronously at its end. Publication has a five-second context and is best effort. No samples are recorded when the observability client is absent. Delivery is not guaranteed.

## 3. Requested workload-generator updates

- Update metric filters, allowlists, stored columns, exports and plots to the 16 current names. Keep historical aliases only for explicitly versioned historical data; changed measurement boundaries are not directly comparable.
- Group by `run_id`; retain `job_id`, timestamp, metric name, numeric duration and `stage_status`. Keep workload metadata (scenario, topology/stream counts, repetition, algorithm if known, deployed revision) alongside samples. These are recommended generator fields, not recorder-emitted attributes.
- Expect 16 distinct successful KPI samples for a complete normal successful run. Allow for asynchronous delivery; flag missing/duplicate samples and incomplete runs. Distinguish skipped stages from unavailable telemetry where evidence permits. Never replace missing measurements with zero.
- Keep failed runs separate. Failed shared-response validation timing can also indicate a valid unsuccessful optimizer result. A successful default-schedule fallback still produces `stage_status=failed` for the total KPI; do not count it as successful optimization.
- For comparable experiments, keep optional predefined-route settings consistent and recorded; disable debug capture (`OAAS_CAPTURE_INPUTS` not equal to `1`). Report sample counts, missing/failure counts and per-KPI mean, median and p95 for comparable successful runs.
- Use `oaas_cnc_end_to_end_ms` as the overall time. Do not add it to the 15 stage timings; stage sums need not equal the total. The completion wait KPI includes polling (currently 500 ms intervals), remaining external processing and communication; it is neither pure algorithm time nor pure framework overhead. Optimizer work may start before the wait. Obtain separate Manager/optimizer measurements for runtime and overhead analysis rather than simply subtracting the wait.
- Limit changes to workload-generator collection, reporting and interpretation. Do not modify CNC instrumentation or invent Manager, optimizer, CPU or memory metrics based on this reference.

## 4. Source and verification

Source files in [`tsn_service/pkg/internalOptimizer/`](https://github.com/TSNTools/OpenCNC/tree/2333c4bc230a9c2c7836e7e5d11de0fc15d320a6/tsn_service/pkg/internalOptimizer): `internalOptimizer.go`, `optimization_job.go`, `oaas_timing.go`, `manager_client.go`, `response_validation.go`, `response_native_validation.go`, `response_apply.go`, `job_snapshot.go`, `snapshot_store.go`.

**Evidence:** KPI definitions and timing boundaries are code-verified. Regression tests were user-reported passing for the KPI update and test-name fix; subsequent remote commits have not been regression-tested in this review. Live telemetry delivery, workload-generator compatibility and experimental results remain unverified. No measured KPI values are provided.
