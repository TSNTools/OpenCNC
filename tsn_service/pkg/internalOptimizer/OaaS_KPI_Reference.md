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
