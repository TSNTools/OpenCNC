// saves and retrieves the original FPM
package internalOptimizer

import (
	"fmt"

	store "OpenCNC/common/store-wrapper"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

const snapshotPrefix = "optimizations.snapshots."

// Allow storage functions to be replaced during unit tests.
// in production, these use OpenCNC's existing etcd storage.
var (
	snapshotWrite = store.SendToStore
	snapshotRead  = store.GetFromStore
)

func saveNativeFPM(
	model *forwardingplane.ForwardingPlaneModel,
) (string, error) {
	if model == nil {
		return "", fmt.Errorf("cannot snapshot nil forwarding plane")
	}

	data, err := proto.Marshal(model)
	if err != nil {
		return "", fmt.Errorf("serialize snapshot: %w", err)
	}

	snapshotID := uuid.NewString()

	if err := snapshotWrite(
		data,
		snapshotPrefix+snapshotID,
	); err != nil {
		return "", describeStoreError("save snapshot", err)
	}

	return snapshotID, nil
}

func loadNativeFPM(
	snapshotID string,
) (*forwardingplane.ForwardingPlaneModel, error) {
	id, err := uuid.Parse(snapshotID)
	if err != nil || id.String() != snapshotID {
		return nil, fmt.Errorf("invalid snapshot ID; expected a canonical UUID")
	}

	data, err := snapshotRead(snapshotPrefix + snapshotID)
	if err != nil {
		return nil, describeStoreError("load snapshot", err)
	}

	var model forwardingplane.ForwardingPlaneModel
	if err := proto.Unmarshal(data, &model); err != nil {
		return nil, fmt.Errorf("deserialize snapshot: %w", err)
	}

	return &model, nil
}
