package internalOptimizer

import (
	"strings"
	"testing"

	"OpenCNC/common/structures/uni"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"

	"google.golang.org/protobuf/proto"
)

func TestStreamChangeMarkersIndependentOfScope(t *testing.T) {
	for _, tc := range []struct {
		name  string
		scope []string
	}{
		{"narrow", []string{"00-00-00-00-00-02/2"}},
		{"full", []string{"00-00-00-00-00-01/1", "00-00-00-00-00-02/2"}},
		{"whole_plane", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fpm := pcpTestPlane()
			task := &optimizer.OptimizationTask{Intent: optimizer.Intent_ADD_STREAM, Scope: &optimizer.Scope{StreamIds: tc.scope}}
			beforeTask, beforeFPM := proto.Clone(task), proto.Clone(fpm)
			options := requestadapter.RequestOptions{Streams: map[string]requestadapter.StreamOptions{
				"00-00-00-00-00-01/1": {Routing: "fixed"},
			}}
			req := &uni.Request{Talker: &uni.TalkerGroup{StrId: fpm.GetStreams()[1].GetDefinition().GetStreamId()}}
			if err := setStreamChangeMarkers(task, fpm, &options, req); err != nil {
				t.Fatal(err)
			}
			if options.Streams["00-00-00-00-00-01/1"].Change != "none" ||
				options.Streams["00-00-00-00-00-02/2"].Change != "add" {
				t.Fatalf("incorrect stream change markers: %+v", options.Streams)
			}
			if options.Streams["00-00-00-00-00-01/1"].Routing != "fixed" {
				t.Fatal("existing routing decision changed")
			}
			if !proto.Equal(task, beforeTask) || !proto.Equal(fpm, beforeFPM) {
				t.Fatal("original task or forwarding plane was modified")
			}
		})
	}
}

func TestStreamChangeMarkersRejectInvalidUNI(t *testing.T) {
	req := pcpTestRequest("00-00-00-00-00-02", 2, 7)
	for _, tc := range []struct {
		name     string
		requests []*uni.Request
		want     string
	}{
		{"absent", nil, "requires incoming UNI"},
		{"missing_identity", []*uni.Request{nil}, "missing UNI stream identity"},
		{"duplicate", []*uni.Request{req, req}, "duplicate UNI stream"},
		{"unknown", []*uni.Request{pcpTestRequest("00-00-00-00-00-03", 3, 7)}, "not found in FPM"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &optimizer.OptimizationTask{Intent: optimizer.Intent_ADD_STREAM}
			options := requestadapter.RequestOptions{}
			err := setStreamChangeMarkers(task, pcpTestPlane(), &options, tc.requests...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q, got %v", tc.want, err)
			}
		})
	}
}

func TestStreamChangeMarkersInitialConfigurationDoesNotRequireUNI(t *testing.T) {
	task := &optimizer.OptimizationTask{Intent: optimizer.Intent_INITIAL_CONFIGURATION}
	options := requestadapter.RequestOptions{}
	if err := setStreamChangeMarkers(task, pcpTestPlane(), &options); err != nil {
		t.Fatal(err)
	}
	if len(options.Streams) != 0 {
		t.Fatal("initial configuration unexpectedly received change markers")
	}
}

func TestStreamChangeMarkersUnsupportedIntent(t *testing.T) {
	for _, intent := range []optimizer.Intent{
		optimizer.Intent_RECONFIGURE_STREAM,
		optimizer.Intent_RECOVERY,
		optimizer.Intent_DEFRAGMENTATION,
		optimizer.Intent_REOPTIMIZATION,
	} {
		t.Run(intent.String(), func(t *testing.T) {
			task := &optimizer.OptimizationTask{Intent: intent}
			options := requestadapter.RequestOptions{}
			err := setStreamChangeMarkers(task, pcpTestPlane(), &options)
			if err == nil || !strings.Contains(err.Error(), "not implemented") || !strings.Contains(err.Error(), intent.String()) {
				t.Fatalf("expected explicit unsupported intent error, got %v", err)
			}
		})
	}
}

// Synthetic marker-level test only; the live removal workflow is not implemented in CNC.
func TestStreamChangeMarkersProvisionalRemoval(t *testing.T) {
	fpm := pcpTestPlane()
	task := &optimizer.OptimizationTask{Intent: optimizer.Intent_REMOVE_STREAM, Scope: &optimizer.Scope{StreamIds: []string{"00-00-00-00-00-01/1", "00-00-00-00-00-02/2"}}}
	beforeTask, beforeFPM := proto.Clone(task), proto.Clone(fpm)
	options := requestadapter.RequestOptions{}
	if err := setStreamChangeMarkers(task, fpm, &options); err == nil || !strings.Contains(err.Error(), "requires incoming UNI") {
		t.Fatalf("removal must not infer identities from scope, got %v", err)
	}
	req := &uni.Request{Talker: &uni.TalkerGroup{StrId: fpm.GetStreams()[1].GetDefinition().GetStreamId()}}
	if err := setStreamChangeMarkers(task, fpm, &options, req); err != nil {
		t.Fatal(err)
	}
	if options.Streams["00-00-00-00-00-01/1"].Change != "none" ||
		options.Streams["00-00-00-00-00-02/2"].Change != "remove" {
		t.Fatalf("incorrect removal markers: %+v", options.Streams)
	}
	if !proto.Equal(task, beforeTask) || !proto.Equal(fpm, beforeFPM) {
		t.Fatal("original task or forwarding plane was modified")
	}
}
