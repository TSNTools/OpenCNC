// CNC OptimizationTask (protobuf) =>  optimizationTask (JSON)
package requestadapter

import (
	"errors"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizationcontract "OpenCNC/tsn_service/pkg/structures/optimization_contract"
)

// reads the task identifier from OpenCNC.
func ExtractTaskID(
	task *optimizationcontract.OptimizationTask,
) (string, error) {
	if task == nil || task.GetTaskId() == "" {
		return "", errors.New("missing optimization task ID")
	}
	return task.GetTaskId(), nil
}

// ExtractOptimizationTask maps OpenCNC protobuf data to Contract v1.4.
// Only fields supported by the contract are included.
func ExtractOptimizationTask(
	task *optimizationcontract.OptimizationTask,
) (map[string]any, error) {
	if task == nil {
		return nil, errors.New("nil optimization task")
	}

	taskID := task.GetTaskId()

	result := map[string]any{
		"taskId":  taskID,
		"intent":  task.GetIntent().String(),
		"trigger": task.GetTrigger().String(),
	}

	// Scope
	if scope := task.GetScope(); scope != nil {
		mapped := map[string]any{}

		if len(scope.GetStreamIds()) > 0 {
			mapped["streamIds"] = scope.GetStreamIds()
		}
		if len(scope.GetLinkIds()) > 0 {
			mapped["linkIds"] = scope.GetLinkIds()
		}
		if len(scope.GetNodeIds()) > 0 {
			mapped["nodeIds"] = scope.GetNodeIds()
		}

		if len(mapped) > 0 {
			result["scope"] = mapped
		}
	}

	// Objectives
	if len(task.GetObjectives()) > 0 {
		objectives := make([]map[string]any, 0, len(task.GetObjectives()))

		for _, obj := range task.GetObjectives() {
			if obj == nil {
				return nil, errors.New("nil optimization objective")
			}

			objectives = append(objectives, map[string]any{
				"metric":   obj.GetMetric().String(),
				"priority": obj.GetPriority(),
				"weight":   obj.GetWeight(),
			})
		}

		result["objectives"] = objectives
	}

	// Constraints
	if len(task.GetConstraints()) > 0 {
		constraints := make([]map[string]any, 0, len(task.GetConstraints()))

		for _, constraint := range task.GetConstraints() {
			if constraint == nil || constraint.GetType() == nil {
				return nil, errors.New("missing constraint type")
			}

			mapped := map[string]any{
				"type":  constraint.GetType().GetId().String(),
				"value": constraint.GetValue(),
			}

			if len(constraint.GetIds()) > 0 {
				mapped["ids"] = constraint.GetIds()
			}

			constraints = append(constraints, mapped)
		}

		result["constraints"] = constraints
	}

	// Change policy: explicitly preserve false boolean values.
	if policy := task.GetChangePolicy(); policy != nil {
		mapped := map[string]any{
			"allowPathChanges":        policy.GetAllowPathChanges(),
			"allowScheduleChanges":    policy.GetAllowScheduleChanges(),
			"allowQueueChanges":       policy.GetAllowQueueChanges(),
			"allowVlanChanges":        policy.GetAllowVlanChanges(),
			"allowStreamMigration":    policy.GetAllowStreamMigration(),
			"preserveExistingStreams": policy.GetPreserveExistingStreams(),
		}

		// Hamza, 10 November 2026:
		// Zero means no changes are permitted.
		mapped["maxChangedStreams"] = policy.GetMaxChangedStreams()
		mapped["maxConfigurationChanges"] = policy.GetMaxConfigurationChanges()

		result["changePolicy"] = mapped
	}

	return result, nil
}

// normalizeTaskScopeStreamIDs maps OpenCNC's StreamId.AsKey() references
// to the stable stream definition IDs derived by ExtractForwardingPlane.
// Unknown references are intentionally retained so shared semantic validation
// rejects them; we must not silently remove an out-of-scope or stale ID.
func normalizeTaskScopeStreamIDs(taskJSON map[string]any, model *forwardingplane.ForwardingPlaneModel) {
	scope, ok := taskJSON["scope"].(map[string]any)
	if !ok {
		return
	}
	ids, ok := scope["streamIds"].([]string)
	if !ok {
		return
	}

	byCNCKey := make(map[string]string, len(model.GetStreams()))
	for _, entry := range model.GetStreams() {
		if entry == nil || entry.GetDefinition() == nil || entry.GetDefinition().GetStreamId() == nil {
			continue // ExtractForwardingPlane checks these before this function is called.
		}
		id := entry.GetDefinition().GetStreamId()
		byCNCKey[id.AsKey()] = StreamKey(id.GetMacAddress(), id.GetUniqueId())
	}

	mapped := make([]string, len(ids))
	for i, id := range ids {
		if derived, exists := byCNCKey[id]; exists {
			mapped[i] = derived
		} else {
			mapped[i] = id
		}
	}
	scope["streamIds"] = mapped
}
