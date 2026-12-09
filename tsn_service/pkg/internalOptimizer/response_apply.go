// Applies validated optimizer configuration changes to a
// copy of the preserved native forwarding-plane model.
package internalOptimizer

import (
	"bytes"
	"encoding/json"
	"fmt"

	streamconfig "OpenCNC/common/structures/stream_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/proto"
)

func checkResponseApplicationInput(validated *validatedOptimizationResult) error {
	if validated == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: no validated result was supplied")
	}
	if validated.OriginalFPM == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: the original forwarding-plane model is missing")
	}
	if validated.Validation == nil {
		return fmt.Errorf("response application requires a validated result and preserved original model: the validation report is missing")
	}
	if validated.OriginalFPM.GetTopology() == nil {
		return fmt.Errorf("response application requires preserved topology: the original forwarding-plane model has no topology")
	}
	return nil
}

func decodeSuccessfulResponse(raw json.RawMessage) (json.RawMessage, error) {
	// Read the generic result envelope without imposing an algorithm-specific
	// response type. Reject changes outside the supported Phase 1 paths below.
	var result struct {
		Status   string `json:"status"`
		Solution struct {
			Changes json.RawMessage `json:"changes"`
		} `json:"solution"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, fmt.Errorf("decode validated optimizer response: %w", err)
	}
	if result.Status != "success" {
		return nil, fmt.Errorf("cannot apply unsuccessful optimizer result: status is %q; expected \"success\"", result.Status)
	}
	return result.Solution.Changes, nil
}

func decodeApplicableChanges(raw json.RawMessage, applicable bool) (map[string]json.RawMessage, error) {
	var changes map[string]json.RawMessage
	if len(raw) == 0 ||
		bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, fmt.Errorf("optimizer response has no changes object: solution.changes is missing or null")
	}
	if err := json.Unmarshal(raw, &changes); err != nil || changes == nil {
		return nil, fmt.Errorf("invalid optimizer changes object: solution.changes must be a JSON object (decoder detail: %v)", err)
	}
	if len(changes) == 0 {
		if applicable {
			return nil, fmt.Errorf("response marked applicable but contains no changes: Applicable is true, but solution.changes is empty")
		}
		return changes, nil // Validated no-op.
	}
	if !applicable {
		return nil, fmt.Errorf("nonempty optimizer changes were marked inapplicable: Applicable is false, but solution.changes contains updates")
	}

	for path := range changes {
		if path != "configuration" && path != "streams" && path != "streamAdditions" {
			return nil, fmt.Errorf("unsupported response change path %q: this adapter supports only configuration, streams and streamAdditions", path)
		}
	}
	return changes, nil
}

func applyStreamChanges(clone *forwardingplane.ForwardingPlaneModel, changes map[string]json.RawMessage) error {
	// Apply validated stream configuration changes.
	// Reject unsupported fields to prevent silent data loss.
	if additionJSON, hasAdditions := changes["streamAdditions"]; hasAdditions {
		if err := applyStagedStreamAdditions(clone, additionJSON); err != nil {
			return fmt.Errorf("apply staged stream additions: %w", err)
		}
	}
	if routeJSON, hasRoutes := changes["streams"]; hasRoutes {
		if err := applyStreamConfigurationUpdates(clone, routeJSON); err != nil {
			return fmt.Errorf("apply generated stream paths: %w", err)
		}
	}
	return nil
}

// Native stream configuration updates support paths,
// transmission offsets and queue assignments.
// Pointers distinguish omitted numeric fields from explicit zero values.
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

// decodeResponseQueueAssignments maps a supplied replacement list to native
// queues on the effective path. An explicit empty list clears assignments.
func decodeResponseQueueAssignments(
	model *forwardingplane.ForwardingPlaneModel,
	path []*streamconfig.StreamHop,
	raw json.RawMessage,
) ([]*streamconfig.QueueAssignment, error) {
	var entries []struct {
		EgressPortID string  `json:"egressPortId"`
		QueueID      *uint32 `json:"queueId"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil || entries == nil {
		return nil, fmt.Errorf("queueAssignments must be an array of native queue assignments")
	}

	assignments := make([]*streamconfig.QueueAssignment, 0, len(entries))
	for _, entry := range entries {
		if entry.EgressPortID == "" || entry.QueueID == nil {
			return nil, fmt.Errorf("queue assignment requires egressPortId and queueId")
		}
		hop := findUniqueEgressHop(path, entry.EgressPortID)
		if hop == nil {
			return nil, fmt.Errorf("queue assignment port %q is absent or ambiguous on the resulting path", entry.EgressPortID)
		}

		// Resolve the native physical port using the bridge and egress port.
		var queueCount int32
		nodeMatches, portMatches := 0, 0
		for _, node := range model.GetTopology().GetNodes() {
			if node.GetName() != hop.GetBridgeId() {
				continue
			}
			nodeMatches++
			for _, port := range node.GetPorts() {
				if port.GetId() == entry.EgressPortID {
					portMatches++
					queueCount = port.GetNumberOfQueues()
				}
			}
		}
		if nodeMatches != 1 || portMatches != 1 || queueCount <= 0 ||
			uint64(*entry.QueueID) >= uint64(queueCount) {
			return nil, fmt.Errorf("queue assignment %s/%s/%d cannot be mapped to a physical queue",
				hop.GetBridgeId(), entry.EgressPortID, *entry.QueueID)
		}
		assignments = append(assignments, &streamconfig.QueueAssignment{
			EgressPortId: entry.EgressPortID,
			QueueId:      *entry.QueueID,
		})
	}
	return assignments, nil
}

// findUniqueEgressHop resolves a port to exactly one path hop.

// ************************* //
func extractResponseChanges(
	raw json.RawMessage,
) (map[string]json.RawMessage, error) {

	var response struct {
		Solution struct {
			Changes map[string]json.RawMessage `json:"changes"`
		} `json:"solution"`
	}

	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, fmt.Errorf("extract response changes: %w", err)
	}

	return response.Solution.Changes, nil
}

func validateNativeChanges(
	originalFPM *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) error {

	if originalFPM == nil {
		return fmt.Errorf("original FPM is missing")
	}

	if originalFPM.GetTopology() == nil {
		return fmt.Errorf("original FPM has no topology")
	}

	for category := range changes {
		switch category {
		case "configuration", "streams", "streamAdditions":
			// Supported change categories.

		default:
			return fmt.Errorf(
				"unsupported native change category: %s",
				category,
			)
		}
	}

	return nil
}

func cloneFPM(original *forwardingplane.ForwardingPlaneModel) (*forwardingplane.ForwardingPlaneModel, error) {
	clone, ok := proto.Clone(original).(*forwardingplane.ForwardingPlaneModel)
	if !ok || clone == nil {
		return nil, fmt.Errorf("clone original forwarding-plane model failed")
	}
	return clone, nil
}

func applyChanges(
	clone *forwardingplane.ForwardingPlaneModel,
	changes map[string]json.RawMessage,
) error {

	if err := applyStreamChanges(clone, changes); err != nil {
		return err
	}

	if err := applyConfigurationChanges(clone, changes); err != nil {
		return err
	}

	return nil
}

func decodeStreamUpdates(
	raw json.RawMessage,
) ([]nativeStreamUpdate, error) {

	var updates []nativeStreamUpdate

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&updates); err != nil {
		return nil, fmt.Errorf(
			"unsupported or invalid stream update: %w", err,
		)
	}

	return updates, nil
}

func applyValidatedOptimizerResponse(
	validated *validatedOptimizationResult,
) (*forwardingplane.ForwardingPlaneModel, error) {

	if validated == nil || validated.Validation == nil {
		return nil, fmt.Errorf("validated optimizer result is required")
	}

	changes, err := extractResponseChanges(validated.OptimizerResult)
	if err != nil {
		return nil, err
	}

	if validated.Validation.Applicable != (len(changes) > 0) {
		return nil, fmt.Errorf("response changes do not match validation report")
	}
	if err := validateNativeChanges(validated.OriginalFPM, changes); err != nil {
		return nil, err
	}

	clone, err := cloneFPM(validated.OriginalFPM)
	if err != nil {
		return nil, err
	}

	if err := applyChanges(clone, changes); err != nil {
		return nil, err
	}

	return clone, nil
}
