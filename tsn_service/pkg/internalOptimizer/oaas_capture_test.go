package internalOptimizer

import (
	"os"
	"path/filepath"
	"testing"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestReturnedFPMCaptureUsesDistinctArtifacts(t *testing.T) {
	_, original := originalRequestAndSnapshotForResponseTest(t)
	cases := []struct {
		name, filename, otherFilename string
		capture                       func(string, *forwardingplane.ForwardingPlaneModel)
	}{
		{"optimized", "start_optimization_return.json", "start_optimization_fallback_return.json", captureOptimizationOutput},
		{"fallback", "start_optimization_fallback_return.json", "start_optimization_return.json", captureFallbackOptimizationOutput},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			tc.capture(dir, original)
			assertCapturedReturnedFPM(t, dir, tc.filename, tc.otherFilename, original)
		})
	}
}

func assertCapturedReturnedFPM(t *testing.T, dir, filename, otherFilename string, expected *forwardingplane.ForwardingPlaneModel) {
	t.Helper()
	path := filepath.Join(dir, filename)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read returned model capture: %v", err)
	}
	var captured forwardingplane.ForwardingPlaneModel
	if err := protojson.Unmarshal(data, &captured); err != nil {
		t.Fatalf("decode captured FPM: %v", err)
	}
	if !proto.Equal(&captured, expected) {
		t.Fatal("captured FPM differs from returned model")
	}
	if _, err := os.Stat(filepath.Join(dir, otherFilename)); !os.IsNotExist(err) {
		t.Fatalf("unexpected alternative return artifact: %v", err)
	}
}

func TestFallbackCaptureDisabledOrUnavailableDoesNotPanic(t *testing.T) {
	_, original := originalRequestAndSnapshotForResponseTest(t)
	captureFallbackOptimizationOutput("", original)
	captureFallbackOptimizationOutput(filepath.Join(t.TempDir(), "missing"), original)
}
