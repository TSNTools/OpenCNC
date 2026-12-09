package internalOptimizer

import (
	"encoding/json"

	streamconfig "OpenCNC/common/structures/stream_config"
	"OpenCNC/common/structures/topology_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	tsncontracts "github.com/Kashaf14/tsn-optimization-contracts"
)

type responseValidationContext struct {
	JobID       string
	OriginalFPM *forwardingplane.ForwardingPlaneModel
	RequestJSON []byte
}

// validatedOptimizationResult is intentionally private to internalOptimizer.
// The preserved native model is not mutated during retrieval or validation.
// Any subsequent configuration merge must clone Original first.
type validatedOptimizationResult struct {
	OriginalFPM     *forwardingplane.ForwardingPlaneModel
	OptimizerResult json.RawMessage
	Validation      *tsncontracts.ResponseValidationReport
}
type nativeStreamID struct {
	MacAddress string  `json:"macAddress"`
	UniqueID   *uint32 `json:"uniqueId"`
}
type nativeRouteHop struct {
	HopNumber     *uint32 `json:"hopNumber"`
	BridgeID      string  `json:"bridgeId"`
	IngressPortID string  `json:"ingressPortId"`
	EgressPortID  string  `json:"egressPortId"`
}
type nativeStreamConfigurationUpdate struct {
	Path              []nativeRouteHop `json:"path"`
	TimeAwareOffsetNs *uint64          `json:"timeAwareOffsetNs"`
	QueueAssignments  json.RawMessage  `json:"queueAssignments,omitempty"`
}
type nativeStreamUpdate struct {
	StreamID      *nativeStreamID                  `json:"streamId"`
	Configuration *nativeStreamConfigurationUpdate `json:"configuration"`
}
type nativeStreamKey struct {
	MacAddress string
	UniqueID   uint32
}
type preparedNativeStreamUpdate struct {
	Stream        *forwardingplane.StreamModel
	Configuration *streamconfig.StreamConfiguration
}
type preparedNativeChanges struct {
	Streams       []preparedNativeStreamUpdate
	Configuration *topology_config.TopologyConfig
}
