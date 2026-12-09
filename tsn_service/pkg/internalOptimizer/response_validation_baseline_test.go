package internalOptimizer

import (
	"OpenCNC/common/structures/topology"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"bytes"
	"testing"
)

func baselinePCPTestFPM() *forwardingplane.ForwardingPlaneModel {
	original := defaultPCPTestFPM()

	for _, node := range original.GetTopology().GetNodes() {
		for _, port := range node.GetPorts() {
			port.Capabilities = &topology.InterfaceCapabilities{
				PortSpeed:   1000,
				SupportsCbs: true,
			}
		}
	}

	return original
}
func TestBaselinePreservesSubmittedForwardingPlane(t *testing.T) {
	expected := []byte(`{"topology":{"nodes":[]},"streams":[]}`)

	request := []byte(`{"schemaVersion":"1.4","forwardingPlane":` +
		string(expected) + `}`)

	baseline, err := extractSubmittedForwardingPlane(request)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(baseline, expected) {
		t.Fatal("baseline differs from submitted forwarding plane")
	}
}

func TestBaselineRejectsMissingForwardingPlane(t *testing.T) {
	request := []byte(`{"schemaVersion":"1.4"}`)

	if _, err := extractSubmittedForwardingPlane(request); err == nil {
		t.Fatal("expected error for missing forwarding plane")
	}
}
