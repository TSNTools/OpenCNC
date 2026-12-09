package internalOptimizer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInfrastructureDiagnosticsHideSensitiveCause(t *testing.T) {
	const marker = "private-test-marker"
	cases := []struct {
		name string
		cause error
		wrap func(string, error) error
		want string
	}{
		{"store refused", fmt.Errorf("%s: %w", marker, syscall.ECONNREFUSED), describeStoreError, "connection was refused"},
		{"store timeout", fmt.Errorf("%s: %w", marker, context.DeadlineExceeded), describeStoreError, "timed out"},
		{"store authentication", status.Error(codes.Unauthenticated, marker), describeStoreError, "rejected authentication"},
		{"store unknown", errors.New(marker), describeStoreError, "storage operation failed"},
		{"file missing", &os.PathError{Op: "open", Path: marker, Err: fs.ErrNotExist}, describeFileError, "file or directory not found"},
		{"file permission", &os.PathError{Op: "write", Path: marker, Err: fs.ErrPermission}, describeFileError, "permission denied"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.wrap("test operation", tc.cause)
			displayed := fmt.Errorf("optimization stage: %w", err)
			if !strings.Contains(displayed.Error(), tc.want) || strings.Contains(displayed.Error(), marker) {
				t.Fatalf("unexpected diagnostic: %v", displayed)
			}
			if !errors.Is(displayed, tc.cause) {
				t.Fatal("original error cause was lost")
			}
		})
	}
}

func TestSnapshotStorageErrorDoesNotExposeRawCause(t *testing.T) {
	useFakeSnapshotStore(t)
	cause := fmt.Errorf("private-test-marker: %w", syscall.ECONNREFUSED)
	snapshotWrite = func([]byte, string) error { return cause }
	_, err := saveNativeFPM(responseApplyOriginal())
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "connection was refused") || strings.Contains(err.Error(), "private-test-marker") {
		t.Fatalf("unexpected snapshot error: %v", err)
	}
}

func TestPredefinedRoutesFileErrorDoesNotExposePath(t *testing.T) {
	path := t.TempDir() + "/private-test-marker"
	_, err := loadPredefinedRoutes(path)
	if !errors.Is(err, fs.ErrNotExist) || !strings.Contains(err.Error(), "file or directory not found") || strings.Contains(err.Error(), path) {
		t.Fatalf("unexpected routes file error: %v", err)
	}
}
