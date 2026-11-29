package requestadapter

import (
	"fmt"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
)

// OpenCNC does not currently provide an explicit queue scheduling
// priority table. Based on Hamza's clarification on 15 November 2026,
// TC7 has the highest priority and TC0 has the lowest priority.
// Since OpenCNC represents egress queue IDs as traffic-class indices,
// we derive the scheduling priority for eight-queue ports accordingly.
//
// This is a mechanism-independent CNC policy, not a hardware-verified
// scheduling configuration. It should be replaced when authoritative
// scheduling priority information becomes available from CNC.
func ApplyDefaultQueuePriorities(
	forwarding map[string]any,
	model *forwardingplane.ForwardingPlaneModel,
) error {
	type portKey struct{ node, port string }

	eligible := make(map[portKey]bool)

	for _, node := range model.GetTopology().GetNodes() {
		for _, port := range node.GetPorts() {
			if port.GetNumberOfQueues() == 8 {
				eligible[portKey{
					node.GetName(),
					port.GetId(),
				}] = true
			}
		}
	}

	config, _ := forwarding["configuration"].(map[string]any)
	nodes, _ := config["nodeConfigs"].([]any)

	for _, item := range nodes {
		node, ok := item.(map[string]any)
		if !ok {
			return fmt.Errorf("invalid projected node configuration")
		}

		nodeID, _ := node["nodeId"].(string)
		ports, _ := node["portConfigs"].([]any)

		for _, item := range ports {
			port, ok := item.(map[string]any)
			if !ok {
				return fmt.Errorf("invalid projected port configuration")
			}

			portID, _ := port["portId"].(string)

			if !eligible[portKey{nodeID, portID}] {
				continue
			}

			if _, exists := port["queuePriorityTable"]; exists {
				return fmt.Errorf(
					"unexpected existing priority table at %s/%s",
					nodeID, portID,
				)
			}

			table := make([]any, 0, 8)

			for queue := 0; queue < 8; queue++ {
				table = append(table, map[string]any{
					"queueId":            queue,
					"schedulingPriority": 8 - queue,
				})
			}

			port["queuePriorityTable"] = table
		}
	}

	return nil
}
