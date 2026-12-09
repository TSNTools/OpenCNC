package internalOptimizer

import (
	"testing"

	"OpenCNC/common/structures/stream"
	streamconfig "OpenCNC/common/structures/stream_config"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"

	"google.golang.org/protobuf/proto"
)

func TestApplyPredefinedRoutesToFPM(t *testing.T) {
	data := []byte(`{
		"format": "study02-traffic-spec-v1",
		"streams": [{
			"unique_id": 1,
			"talker": {
				"node": "ES1",
				"port": "P1",
				"mac": "02:00:00:00:00:01"
			},
			"listener": {
				"node": "ES2",
				"port": "P1",
				"mac": "02:00:00:00:00:02"
			},
			"vlan_id": 100,
			"path": [{
				"hopNumber": 0,
				"bridgeId": "SW1",
				"ingressPortId": "P1",
				"egressPortId": "P2"
			}]
		}]
	}`)

	routes, err := decodePredefinedRoutes(data)
	if err != nil {
		t.Fatal(err)
	}

	fpm := &forwardingplane.ForwardingPlaneModel{
		Streams: []*forwardingplane.StreamModel{
			{
				Definition: &stream.Stream{
					StreamId: &stream.StreamId{
						MacAddress: "02:00:00:00:00:01",
						UniqueId:   1,
					},
					TalkerNodeId:    "ES1",
					ListenerNodeIds: []string{"ES2"},
				},
				Configuration: &streamconfig.StreamConfiguration{
					Description: "Existing configuration",
				},
			},
		},
	}

	before := proto.Clone(fpm)

	updated, err := applyPredefinedRoutestoFPM(fpm, routes)
	if err != nil {
		t.Fatal(err)
	}

	expected := proto.Clone(fpm).(*forwardingplane.ForwardingPlaneModel)

	expected.Streams[0].Configuration.VlanId = proto.Uint32(100)

	expected.Streams[0].Configuration.Path = []*streamconfig.StreamHop{
		{
			HopNumber:     0,
			BridgeId:      "SW1",
			IngressPortId: "P1",
			EgressPortId:  "P2",
		},
	}

	if !proto.Equal(updated, expected) {
		t.Fatal("incorrect route assignment or modified unrelated fields")
	}

	if !proto.Equal(fpm, before) {
		t.Fatal("original FPM was modified")
	}
}

// Basic failure-case tests
func TestApplyPredefinedRoutesRejectsInvalidInput(t *testing.T) {
	cases := []struct {
		name   string
		modify func(*forwardingplane.ForwardingPlaneModel,
			[]predefinedRouteStream) []predefinedRouteStream
	}{
		{
			name: "duplicate route",
			modify: func(fpm *forwardingplane.ForwardingPlaneModel,
				routes []predefinedRouteStream) []predefinedRouteStream {
				return append(routes, routes[0])
			},
		},
		{
			name: "unmatched route",
			modify: func(fpm *forwardingplane.ForwardingPlaneModel,
				routes []predefinedRouteStream) []predefinedRouteStream {
				routes[0].UniqueID = proto.Uint32(999)
				return routes
			},
		},
		{
			name: "missing route",
			modify: func(fpm *forwardingplane.ForwardingPlaneModel,
				routes []predefinedRouteStream) []predefinedRouteStream {
				return nil
			},
		},
		{
			name: "conflicting VLAN",
			modify: func(fpm *forwardingplane.ForwardingPlaneModel,
				routes []predefinedRouteStream) []predefinedRouteStream {
				fpm.Streams[0].Configuration.VlanId = proto.Uint32(200)
				return routes
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fpm := &forwardingplane.ForwardingPlaneModel{
				Streams: []*forwardingplane.StreamModel{
					{
						Definition: &stream.Stream{
							StreamId: &stream.StreamId{
								MacAddress: "02:00:00:00:00:01",
								UniqueId:   1,
							},
							TalkerNodeId:    "ES1",
							ListenerNodeIds: []string{"ES2"},
						},
						Configuration: &streamconfig.StreamConfiguration{},
					},
				},
			}

			routes := []predefinedRouteStream{
				{
					UniqueID: proto.Uint32(1),
					Talker: predefinedRouteEndpoint{
						Node: "ES1",
						MAC:  "02:00:00:00:00:01",
					},
					Listener: predefinedRouteEndpoint{
						Node: "ES2",
					},
					VLANID: proto.Uint32(100),
					Path: []nativeRouteHop{
						{
							HopNumber:     proto.Uint32(0),
							BridgeID:      "SW1",
							IngressPortID: "P1",
							EgressPortID:  "P2",
						},
					},
				},
			}

			routes = tc.modify(fpm, routes)
			before := proto.Clone(fpm)

			if _, err := applyPredefinedRoutestoFPM(fpm, routes); err == nil {
				t.Fatal("expected route assignment error")
			}

			if !proto.Equal(fpm, before) {
				t.Fatal("original FPM was modified")
			}
		})
	}
}

func TestBuildRequestOptionsPredefinedRouting(t *testing.T) {
	t.Setenv("OAAS_MECHANISM", "CBS")
	t.Setenv("OAAS_FULL_FLOW", "true")

	fpm := nativeRouteApplyOriginal()
	fpm.Streams = fpm.Streams[:1]

	fpm.Streams[0].Configuration.Path = []*streamconfig.StreamHop{
		{
			HopNumber:     0,
			BridgeId:      "SW1",
			IngressPortId: "P1",
			EgressPortId:  "P4",
		},
	}

	id := fpm.Streams[0].Definition.StreamId
	key := requestadapter.StreamKey(
		id.GetMacAddress(),
		id.GetUniqueId(),
	)

	t.Run("enabled", func(t *testing.T) {
		t.Setenv("OAAS_PREDEFINED_ROUTES_FILE", "routes.json")

		options, err := buildRequestOptions(fpm, false)
		if err != nil {
			t.Fatal(err)
		}

		if options.Streams[key].Routing != "fixed" {
			t.Fatal("expected fixed routing")
		}
	})

	t.Run("disabled", func(t *testing.T) {
		t.Setenv("OAAS_PREDEFINED_ROUTES_FILE", "")

		options, err := buildRequestOptions(fpm, false)
		if err != nil {
			t.Fatal(err)
		}

		if options.Streams[key].Routing != "" {
			t.Fatal("default routing must remain unchanged")
		}
	})
}
