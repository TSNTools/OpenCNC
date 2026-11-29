package requestadapter

import (
	"encoding/json"
	"strings"
	"testing"

	forwardingplane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"

	"google.golang.org/protobuf/encoding/protojson"
)

const testForwardingPlane = `{
  "metadata": {"modelId":"network-001","revision":"17","description":"CNC-only"},
  "topology": {
    "nodes": [
      {"name":"ES1","type":"END_STATION","ports":[{"id":"P1","number_of_queues":8,"capabilities":{"port_speed":1000}}]},
      {"name":"SW1","type":"BRIDGE","ports":[
        {"id":"P1","number_of_queues":8,"capabilities":{"port_speed":1000,"supportsTas":true}},
        {"id":"P2","number_of_queues":8,"capabilities":{"port_speed":1000,"supportsCbs":true,"supportsTas":true}}
      ]},
      {"name":"ES2","type":"END_STATION","ports":[{"id":"P1","number_of_queues":8,"capabilities":{"port_speed":1000}}]}
    ],
    "links": [
      {"id":"link-1","source_node":"ES1","destination_node":"SW1","source_port":"P1","destination_port":"P1","propagation_delay_ns":"1000","bandwidth_mbps":"1000"},
      {"id":"link-2","source_node":"SW1","destination_node":"ES2","source_port":"P2","destination_port":"P1","propagation_delay_ns":"1000","bandwidth_mbps":"1000"}
    ]
  },
  "configuration": {"configId":"cfg-001","nodeConfigs":[{"nodeId":"SW1","portConfigs":[
    {"portId":"P2","pcpMappingEnabled":true,"gcl":{"scheduleId":"test-schedule","cycleTime":"1000000","entries":[{"index":0,"timeInterval":"100000","gateStates":"IA=="}]},
    "pcpConfig":{"trafficClassTable":[{"priority":5,"egressQueueId":5}]}}
  ]}]},
  "streams": [{"definition": {
    "streamId":{"macAddress":"02:00:00:00:00:01","uniqueId":1},
    "talkerNodeId":"ES1","listenerNodeIds":["ES2"],
    "trafficSpec":{"maxFrameSize":"500","maxIntervalFrames":"1","intervalNs":"1000000"},
    "userToNetworkRequirements":{"maxLatencyNs":"1000000"},"trafficClassId":"M1"
  },"configuration":{"pcp":5}}]
}`

func loadV13Schema(t *testing.T) []byte {
	t.Helper()
	return SchemaJSON()
}

func parseForwardingPlane(t *testing.T, input string) *forwardingplane.ForwardingPlaneModel {
	t.Helper()
	var model forwardingplane.ForwardingPlaneModel
	if err := protojson.Unmarshal([]byte(input), &model); err != nil {
		t.Fatal(err)
	}
	return &model
}

func TestExtractForwardingPlaneV13(t *testing.T) {
	model := parseForwardingPlane(t, testForwardingPlane)
	result, err := ExtractForwardingPlane(model, loadV13Schema(t))
	if err != nil {
		t.Fatal(err)
	}

	// Check actual JSON serialization, not just a Go struct.
	output, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(output, &out); err != nil {
		t.Fatal(err)
	}
	metadata := out["metadata"].(map[string]any)
	if _, exists := metadata["revision"]; exists {
		t.Fatal("CNC model revision leaked into optimizer JSON")
	}
	if metadata["modelId"] != "network-001" {
		t.Fatal("modelId was not preserved")
	}
	configuration := out["configuration"].(map[string]any)
	if _, exists := configuration["configId"]; exists {
		t.Fatal("CNC configId leaked into optimizer JSON")
	}
	streams := out["streams"].([]any)
	definition := streams[0].(map[string]any)["definition"].(map[string]any)
	if definition["id"] != "02:00:00:00:00:01/1" {
		t.Fatalf("unexpected derived stream id: %v", definition["id"])
	}
	spec := definition["trafficSpec"].(map[string]any)
	if spec["maxFrameSize"] != float64(500) {
		t.Fatalf("uint64 was not converted to JSON number: %v", spec["maxFrameSize"])
	}
	nodes := out["topology"].(map[string]any)["nodes"].([]any)
	portCaps := nodes[1].(map[string]any)["ports"].([]any)[0].(map[string]any)["capabilities"].(map[string]any)
	if _, exists := portCaps["supportsTas"]; exists {
		t.Fatal("duplicate supportsTas capability leaked into topology")
	}
	gcl := configuration["nodeConfigs"].([]any)[0].(map[string]any)["portConfigs"].([]any)[0].(map[string]any)["gcl"].(map[string]any)
	entry := gcl["entries"].([]any)[0].(map[string]any)
	if _, exists := entry["index"]; exists {
		t.Fatal("removed v1.2 GCL index is still present")
	}
	if entry["timeInterval"] != float64(100000) {
		t.Fatal("GCL duration mapping failed")
	}

	capabilities := ExtractPortCapabilities(model)
	var device map[string]any

	for _, item := range capabilities["devices"].([]any) {
		candidate := item.(map[string]any)
		if candidate["nodeId"] == "SW1" {
			device = candidate
			break
		}
	}

	if device == nil {
		t.Fatal("SW1 capabilities not found")
	}
	swP2 := device["ports"].(map[string]any)["P2"].(map[string]any)
	cbs := swP2["mechanisms"].(map[string]any)["CBS"].(map[string]any)
	if cbs["supported"] != true {
		t.Fatal("CBS port hardware support was not mapped")
	}
	if _, exists := cbs["supportedQueues"]; exists {
		t.Fatal("supportedQueues must not be fabricated from number_of_queues")
	}
}

func TestForwardingPlaneRejectsUnsafeInteger(t *testing.T) {
	// The schema uses JSON integer -> JS number. We must not lose precision.
	large := strings.Replace(testForwardingPlane, `"maxFrameSize":"500"`, `"maxFrameSize":"9007199254740992"`, 1)
	model := parseForwardingPlane(t, large)
	_, err := ExtractForwardingPlane(model, loadV13Schema(t))
	if err == nil || !strings.Contains(err.Error(), "safe JSON range") {
		t.Fatalf("expected loss-of-precision error, got %v", err)
	}
}

func TestForwardingPlaneRejectsDisabledPort(t *testing.T) {
	bad := strings.Replace(testForwardingPlane,
		`"portId":"P2","pcpMappingEnabled":true`,
		`"portId":"P2","adminState":"ADMIN_STATE_DISABLED","pcpMappingEnabled":true`, 1)
	model := parseForwardingPlane(t, bad)
	_, err := ExtractForwardingPlane(model, loadV13Schema(t))
	if err == nil || !strings.Contains(err.Error(), "disabled port") {
		t.Fatalf("expected unsafe topology rejection, got %v", err)
	}
}

func TestExtractPortMechanismCapabilities(t *testing.T) {
	input := strings.Replace(
		testForwardingPlane,
		`"supportsCbs":true,"supportsTas":true`,
		`"supportsCbs":true,"supportsTas":true,"supportsFrer":true,"supportsFramePreemption":true`,
		1,
	)

	if input == testForwardingPlane {
		t.Fatal("test fixture modification failed")
	}

	model := parseForwardingPlane(t, input)
	caps := ExtractPortCapabilities(model)

	devices := caps["devices"].([]any)
	if len(devices) != 3 {
		t.Fatalf("expected 3 devices, got %d", len(devices))
	}

	var device map[string]any

	for _, item := range devices {
		candidate := item.(map[string]any)
		if candidate["nodeId"] == "SW1" {
			device = candidate
			break
		}
	}

	if device == nil {
		t.Fatal("SW1 capabilities not found")
	}

	port := device["ports"].(map[string]any)["P2"].(map[string]any)
	mechanisms := port["mechanisms"].(map[string]any)

	for _, name := range []string{"CBS", "TAS", "FRER"} {
		mechanism := mechanisms[name].(map[string]any)
		if mechanism["supported"] != true {
			t.Errorf("%s support was not mapped", name)
		}
	}

	tas := mechanisms["TAS"].(map[string]any)
	if tas["framePreemptionSupported"] != true {
		t.Error("frame preemption support was not mapped")
	}
}

func TestB4ZeroJitterPreserved(t *testing.T) {
	input := strings.Replace(
		testForwardingPlane,
		`"maxLatencyNs":"1000000"`,
		`"maxLatencyNs":"1000000","maxJitterNs":"0"`,
		1,
	)

	model := parseForwardingPlane(t, input)

	result, err := ExtractForwardingPlane(model, SchemaJSON())
	if err != nil {
		t.Fatal(err)
	}

	streams := result["streams"].([]any)
	definition := streams[0].(map[string]any)["definition"].(map[string]any)

	requirements := definition["userToNetworkRequirements"].(map[string]any)

	value, exists := requirements["maxJitterNs"]
	if !exists || value != uint64(0) {
		t.Fatalf("expected maxJitterNs=0, got %v", value)
	}
}

func TestTASInputFieldMapping(t *testing.T) {
	input := strings.Replace(
		testForwardingPlane,
		`"name":"SW1","type":"BRIDGE"`,
		`"name":"SW1","type":"BRIDGE","properties":{"processing_delay_ns":1200}`,
		1,
	)

	input = strings.Replace(
		input,
		`"supportsCbs":true,"supportsTas":true`,
		`"supportsCbs":true,"supportsTas":true,"supportsTimeSync":true,"mode":"FD"`,
		1,
	)

	input = strings.Replace(
		input,
		`"portId":"P2","pcpMappingEnabled":true`,
		`"portId":"P2","pcpMappingEnabled":true,"queueConfigs":[{"queueId":5,"scheduling":"TIME_AWARE_SCHEDULING"}]`,
		1,
	)

	for _, tc := range []struct {
		name   string
		offset string
		exists bool
		value  uint64
	}{
		{"MissingOffset", "", false, 0},
		{"ZeroOffset", `,"timeAwareOffsetNs":"0"`, true, 0},
		{"NonZeroOffset", `,"timeAwareOffsetNs":"5000"`, true, 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modified := strings.Replace(
				input,
				`"configuration":{"pcp":5}`,
				`"configuration":{"pcp":5`+tc.offset+`}`,
				1,
			)

			model := parseForwardingPlane(t, modified)

			result, err := ExtractForwardingPlane(model, SchemaJSON())
			if err != nil {
				t.Fatal(err)
			}

			topology := result["topology"].(map[string]any)
			nodes := topology["nodes"].([]any)
			sw := nodes[1].(map[string]any)

			properties := sw["properties"].(map[string]any)
			if properties["processing_delay_ns"] != uint64(1200) {
				t.Fatal("processing delay not preserved")
			}

			ports := sw["ports"].([]any)
			caps := ports[1].(map[string]any)["capabilities"].(map[string]any)

			if caps["supportsTimeSync"] != true || caps["mode"] != "FD" {
				t.Fatal("TAS port capabilities not preserved")
			}

			config := result["configuration"].(map[string]any)
			nc := config["nodeConfigs"].([]any)[0].(map[string]any)
			pc := nc["portConfigs"].([]any)[0].(map[string]any)

			queues := pc["queueConfigs"].([]any)
			queue := queues[0].(map[string]any)

			if queue["scheduling"] != "TIME_AWARE_SCHEDULING" {
				t.Fatal("TAS queue scheduling not preserved")
			}

			gcl := pc["gcl"].(map[string]any)
			if gcl["cycleTime"] != uint64(1000000) {
				t.Fatal("GCL cycle time not preserved")
			}

			streams := result["streams"].([]any)
			sc := streams[0].(map[string]any)["configuration"].(map[string]any)

			value, exists := sc["timeAwareOffsetNs"]

			if exists != tc.exists {
				t.Fatal("incorrect offset presence")
			}

			if exists && value != tc.value {
				t.Fatalf("unexpected offset: %v", value)
			}
		})
	}
}
