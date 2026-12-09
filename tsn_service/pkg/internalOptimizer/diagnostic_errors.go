package internalOptimizer

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep the original cause available to errors.Is and errors.As without
// including potentially sensitive infrastructure details in displayed errors.
type safeDiagnosticError struct {
	message string
	cause   error
}

func (e *safeDiagnosticError) Error() string { return e.message }
func (e *safeDiagnosticError) Unwrap() error { return e.cause }

func describeStoreError(operation string, err error) error {
	if err == nil {
		return nil
	}
	reason := "storage operation failed; check the CNC store and its configuration"
	var networkErr net.Error
	switch {
	case errors.Is(err, context.Canceled), status.Code(err) == codes.Canceled:
		reason = "the storage operation was canceled"
	case errors.Is(err, context.DeadlineExceeded), status.Code(err) == codes.DeadlineExceeded:
		reason = "the storage operation timed out (deadline exceeded)"
	case errors.Is(err, syscall.ECONNREFUSED):
		reason = "the connection was refused; check whether the CNC store is running"
	case errors.As(err, &networkErr) && networkErr.Timeout():
		reason = "the storage connection timed out"
	case status.Code(err) == codes.Unavailable:
		reason = "the CNC store is unavailable; check its connectivity and service status"
	case status.Code(err) == codes.Unauthenticated:
		reason = "the CNC store rejected authentication; check its access configuration"
	case status.Code(err) == codes.PermissionDenied, errors.Is(err, fs.ErrPermission):
		reason = "permission denied; check access to the CNC store"
	case status.Code(err) == codes.NotFound, errors.Is(err, fs.ErrNotExist):
		reason = "the requested data was not found in the CNC store"
	}
	return &safeDiagnosticError{operation + ": " + reason, err}
}

func describeFileError(operation string, err error) error {
	if err == nil {
		return nil
	}
	reason := "file operation failed; check the configured location and access permissions"
	switch {
	case errors.Is(err, fs.ErrNotExist):
		reason = "file or directory not found; check the configured location"
	case errors.Is(err, fs.ErrPermission):
		reason = "permission denied; check file or directory access"
	case errors.Is(err, syscall.ENOSPC):
		reason = "insufficient disk space"
	case errors.Is(err, syscall.EISDIR):
		reason = "expected a file but found a directory"
	}
	return &safeDiagnosticError{operation + ": " + reason, err}
}
