package internalOptimizer

import (
	streamconfig "OpenCNC/common/structures/stream_config"
	"OpenCNC/tsn_service/pkg/internalOptimizer/requestadapter"
	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"

	"google.golang.org/protobuf/proto"
)

type predefinedRouteEndpoint struct {
	Node string `json:"node"`
	Port string `json:"port"`
	MAC  string `json:"mac"`
}

type predefinedRouteStream struct {
	UniqueID *uint32                 `json:"unique_id"`
	Talker   predefinedRouteEndpoint `json:"talker"`
	Listener predefinedRouteEndpoint `json:"listener"`
	VLANID   *uint32                 `json:"vlan_id"`
	Path     []nativeRouteHop        `json:"path"`
}

func decodePredefinedRoutes(data []byte) ([]predefinedRouteStream, error) {
	var workload struct {
		Format  string                  `json:"format"`
		Streams []predefinedRouteStream `json:"streams"`
	}

	if err := json.Unmarshal(data, &workload); err != nil {
		return nil, fmt.Errorf("decode predefined routes: %w", err)
	}

	if workload.Format != "study02-traffic-spec-v1" {
		return nil, fmt.Errorf("unsupported workload format: %q", workload.Format)
	}

	if len(workload.Streams) == 0 {
		return nil, fmt.Errorf("workload contains no streams")
	}

	for i, stream := range workload.Streams {
		if stream.UniqueID == nil || stream.VLANID == nil {
			return nil, fmt.Errorf(
				"stream %d is missing identity or VLAN ID", i,
			)
		}

		if len(stream.Path) == 0 {
			return nil, fmt.Errorf(
				"stream %d has no predefined path", i,
			)
		}
	}

	return workload.Streams, nil
}

func validatePredefinedRoute(s predefinedRouteStream) error {
	for _, endpoint := range []predefinedRouteEndpoint{
		s.Talker, s.Listener,
	} {
		mac, err := net.ParseMAC(endpoint.MAC)

		if err != nil || len(mac) != 6 {
			return fmt.Errorf("invalid endpoint MAC address")
		}

		if strings.TrimSpace(endpoint.Node) == "" ||
			strings.TrimSpace(endpoint.Port) == "" {
			return fmt.Errorf("missing endpoint node or port")
		}
	}

	if s.Talker.Node == s.Listener.Node {
		return fmt.Errorf("talker and listener must differ")
	}

	seen := make(map[string]bool)

	for i, hop := range s.Path {
		if hop.HopNumber == nil ||
			*hop.HopNumber != uint32(i) {
			return fmt.Errorf("invalid hop number at index %d", i)
		}

		if strings.TrimSpace(hop.BridgeID) == "" ||
			strings.TrimSpace(hop.IngressPortID) == "" ||
			strings.TrimSpace(hop.EgressPortID) == "" {
			return fmt.Errorf("incomplete hop at index %d", i)
		}

		if seen[hop.BridgeID] {
			return fmt.Errorf("repeated bridge %s", hop.BridgeID)
		}

		seen[hop.BridgeID] = true
	}

	return nil
}
func loadPredefinedRoutes(filePath string) ([]predefinedRouteStream, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, describeFileError("read predefined routes (OAAS_PREDEFINED_ROUTES_FILE)", err)
	}

	return decodePredefinedRoutes(data)
}

// before assigning paths to the FPM,  identify the correct route for each stream using its talker MAC address and unique ID.
func indexPredefinedRoutes(
	routes []predefinedRouteStream,
) (map[string]predefinedRouteStream, error) {
	index := make(map[string]predefinedRouteStream)

	for _, route := range routes {
		key := requestadapter.StreamKey(
			route.Talker.MAC,
			*route.UniqueID,
		)

		if _, exists := index[key]; exists {
			return nil, fmt.Errorf(
				"duplicate predefined route for stream %q", key,
			)
		}

		index[key] = route
	}

	return index, nil
}

func toNativeRoute(
	path []nativeRouteHop,
) ([]*streamconfig.StreamHop, error) {
	hops := make([]*streamconfig.StreamHop, 0, len(path))

	for i, hop := range path {
		if hop.HopNumber == nil {
			return nil, fmt.Errorf(
				"missing hop number at index %d", i,
			)
		}

		hops = append(hops, &streamconfig.StreamHop{
			HopNumber:     *hop.HopNumber,
			BridgeId:      hop.BridgeID,
			IngressPortId: hop.IngressPortID,
			EgressPortId:  hop.EgressPortID,
		})
	}

	return hops, nil
}

// - Matches streams using the existing composite stream identity.
// - Assigns predefined paths and VLAN IDs.
// - Preserves all unrelated FPM fields.
// - Keeps the original FPM unchanged if assignment fails.
// - Performs only basic data-matching checks, leaving route semantics to shared validation.

// Design assumption: For our isolated experiments, the workload and FPM must contain exactly the same stream set, with one listener per stream.
func applyPredefinedRoutestoFPM(
	fpm *forwardingplane.ForwardingPlaneModel,
	routes []predefinedRouteStream,
) (*forwardingplane.ForwardingPlaneModel, error) {
	if fpm == nil {
		return nil, fmt.Errorf("forwarding plane is missing")
	}

	index, err := indexPredefinedRoutes(routes)
	if err != nil {
		return nil, err
	}

	updated := proto.Clone(fpm).(*forwardingplane.ForwardingPlaneModel)

	for _, s := range updated.GetStreams() {
		definition := s.GetDefinition()
		id := definition.GetStreamId()

		if id == nil || id.GetMacAddress() == "" {
			return nil, fmt.Errorf("missing FPM stream identity")
		}

		key := requestadapter.StreamKey(
			id.GetMacAddress(),
			id.GetUniqueId(),
		)

		route, exists := index[key]
		if !exists {
			return nil, fmt.Errorf("missing predefined route for %q", key)
		}

		listeners := definition.GetListenerNodeIds()

		if definition.GetTalkerNodeId() != route.Talker.Node ||
			len(listeners) != 1 || listeners[0] != route.Listener.Node {
			return nil, fmt.Errorf("endpoint mismatch for %q", key)
		}

		hops, err := toNativeRoute(route.Path)
		if err != nil {
			return nil, err
		}

		if s.Configuration == nil {
			s.Configuration = &streamconfig.StreamConfiguration{}
		}

		cfg := s.Configuration

		if cfg.VlanId != nil && *cfg.VlanId != *route.VLANID {
			return nil, fmt.Errorf("VLAN mismatch for %q", key)
		}

		if len(cfg.Path) > 0 {
			if !proto.Equal(
				&streamconfig.StreamConfiguration{Path: cfg.Path},
				&streamconfig.StreamConfiguration{Path: hops},
			) {
				return nil, fmt.Errorf("existing route conflict for %q", key)
			}
		}

		cfg.Path = hops
		cfg.VlanId = proto.Uint32(*route.VLANID)

		delete(index, key)
	}

	if len(index) != 0 {
		return nil, fmt.Errorf("unmatched predefined routes")
	}

	return updated, nil
}

func preparePredefinedRoutes(
	fpm *forwardingplane.ForwardingPlaneModel,
	routeFile string,
) (*forwardingplane.ForwardingPlaneModel, error) {

	routes, err := loadPredefinedRoutes(routeFile)
	if err != nil {
		return nil, fmt.Errorf("OaaS route loading: %w", err)
	}

	routedFPM, err := applyPredefinedRoutestoFPM(fpm, routes)
	if err != nil {
		return nil, fmt.Errorf("OaaS route assignment: %w", err)
	}

	return routedFPM, nil
}
