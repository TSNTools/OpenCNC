// for debugging and capturing
package internalOptimizer

import (
	"fmt"
	"os"
	"path/filepath"

	forwarding_plane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"

	"google.golang.org/protobuf/encoding/protojson"
)

func captureOptimizationInputs(
	task *optimizer.OptimizationTask,
	fpm *forwarding_plane.ForwardingPlaneModel,
) (string, error) {

	dir, err := os.MkdirTemp("", "oaas-cnc-capture-")
	if err != nil {
		return "", describeFileError("create input capture directory", err)
	}

	marshal := protojson.MarshalOptions{Indent: "  "}

	taskJSON, err := marshal.Marshal(task)
	if err != nil {
		return "", err
	}

	fpmJSON, err := marshal.Marshal(fpm)
	if err != nil {
		return "", err
	}

	if err := os.WriteFile(
		filepath.Join(dir, "optimization_task.json"),
		taskJSON, 0600,
	); err != nil {
		return "", describeFileError("write captured optimization task", err)
	}

	if err := os.WriteFile(
		filepath.Join(dir, "forwarding_plane.json"),
		fpmJSON, 0600,
	); err != nil {
		return "", describeFileError("write captured forwarding-plane model", err)
	}

	fmt.Printf(
		"[OAAS-CAPTURE] Input JSON saved in %s\n", dir,
	)

	return dir, nil
}

const (
	optimizationReturnFilename = "start_optimization_return.json"
	fallbackReturnFilename     = "start_optimization_fallback_return.json"
)

func captureOptimizationOutput(
	captureDir string,
	fpm *forwarding_plane.ForwardingPlaneModel,
) {
	captureReturnedFPM(captureDir, optimizationReturnFilename, fpm)
}

func captureFallbackOptimizationOutput(
	captureDir string,
	fpm *forwarding_plane.ForwardingPlaneModel,
) {
	captureReturnedFPM(captureDir, fallbackReturnFilename, fpm)
}

// Capture the actual returned model without changing the optimization outcome.
func captureReturnedFPM(
	captureDir string,
	filename string,
	fpm *forwarding_plane.ForwardingPlaneModel,
) {
	if captureDir == "" {
		return
	}

	marshal := protojson.MarshalOptions{Indent: "  "}

	data, err := marshal.Marshal(fpm)
	if err != nil {
		fmt.Printf(
			"[OAAS-CAPTURE] Return capture failed: %v\n", err,
		)
		return
	}

	path := filepath.Join(captureDir, filename)

	if err := os.WriteFile(path, data, 0600); err != nil {
		fmt.Printf(
			"[OAAS-CAPTURE] Return capture failed: %v\n", describeFileError("write captured output", err),
		)
		return
	}

	fmt.Printf(
		"[OAAS-CAPTURE] Return JSON saved in %s\n", path,
	)
}

func captureManagerResponse(body []byte, jobID string) {
	capture, err := os.CreateTemp(
		"", "oaas-manager-response-*.json",
	)

	if err != nil {
		fmt.Printf(
			"[OAAS-CAPTURE] Manager response capture failed: %v\n",
			describeFileError("create response capture file", err),
		)
		return
	}

	_, writeErr := capture.Write(body)
	closeErr := capture.Close()

	if writeErr != nil || closeErr != nil {
		_ = os.Remove(capture.Name())

		fmt.Printf(
			"[OAAS-CAPTURE] Manager response capture failed: write=%v close=%v\n",
			describeFileError("write response capture", writeErr), describeFileError("close response capture", closeErr),
		)
		return
	}

	fmt.Printf(
		"[OAAS-CAPTURE] Manager response JSON saved in %s jobID=%s\n",
		capture.Name(), jobID,
	)
}
