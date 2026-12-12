package internalOptimizer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"OpenCNC/common/observability"
	store "OpenCNC/common/store-wrapper"
	"OpenCNC/common/structures/qbv"
	"OpenCNC/common/structures/stream_config"
	"OpenCNC/common/structures/topology_config"
	"OpenCNC/common/structures/uni"
	forwarding_plane "OpenCNC/tsn_service/pkg/structures/forwarding_plane"
	optimizer "OpenCNC/tsn_service/pkg/structures/optimization_contract"

	"github.com/ghodss/yaml"
)

var defaultSchedID = "default_schedule"
var defaultSchedulePath = "/home/opencnc/OpenCNC/tsn_service/configs/default-schedule.yaml"

func StartOptimization(
	ctx context.Context,
	obs *observability.Client,
	task *optimizer.OptimizationTask,
	allRequestData []*uni.Request,
) (*forwarding_plane.ForwardingPlaneModel, error) {
	// initialize timing measurements.
	totalStarted := time.Now()

	captureEnabled := os.Getenv("OAAS_CAPTURE_INPUTS") == "1"
	if captureEnabled {
		fmt.Printf(
			"[OAAS-CAPTURE] StartOptimization entered: taskID=%s intent=%s trigger=%s requests=%d\n",
			task.GetTaskId(),
			task.GetIntent().String(),
			task.GetTrigger().String(),
			len(allRequestData),
		)
	}

	timings := newOAASTimingRecorder(obs)
	completed := false

	defer func() {
		timings.recordStageTiming(
			"oaas_cnc_end_to_end_ms", totalStarted, completed,
		)
		timings.publishTimingsAsync()
	}()

	// Retrieve and preserve the original CNC model.
	dataStarted := time.Now()
	originalFPM := createForwardingPlaneModel(ctx, obs)
	if originalFPM == nil {
		timings.recordStageTiming("oaas_cnc_data_ms", dataStarted, false)
		return nil, fmt.Errorf(
			"failed to create forwarding-plane model",
		)
	}

	// Prepare predefined routes if configured.
	fpm := originalFPM
	routeFile := os.Getenv("OAAS_PREDEFINED_ROUTES_FILE")
	usePredefinedRoutes := routeFile != ""

	if usePredefinedRoutes {
		routedFPM, err := preparePredefinedRoutes(fpm, routeFile)
		if err != nil {
			timings.recordStageTiming("oaas_cnc_data_ms", dataStarted, false)
			return nil, err
		}

		fpm = routedFPM
	}

	deviceModels, err := loadNodeDeviceModels(fpm)
	timings.recordStageTiming("oaas_cnc_data_ms", dataStarted, err == nil)

	if err != nil {
		return nil, fmt.Errorf("OaaS DeviceModel lookup: %w", err)
	}

	var captureDir string

	if captureEnabled {
		captureDir, err = captureOptimizationInputs(task, fpm)
		if err != nil {
			return nil, fmt.Errorf("input capture: %w", err)
		}
	}

	// Execute the complete optimization workflow.
	updated, err := executeJob(
		ctx, task, fpm, deviceModels, timings,
		usePredefinedRoutes, allRequestData...,
	)

	if err != nil {
		if errors.Is(err, errOptimizerUnsuccessful) ||
			errors.Is(err, errSharedResponseValidation) {
			fallback, fallbackErr := handleOptimizationFallback(ctx, obs, task.GetTaskId(), originalFPM, err)
			if fallbackErr == nil && captureEnabled {
				captureFallbackOptimizationOutput(captureDir, fallback)
			}
			return fallback, fallbackErr
		}

		return nil, fmt.Errorf("OaaS optimization: %w", err)
	}

	if captureEnabled {
		captureOptimizationOutput(captureDir, updated)
	}

	completed = true
	return updated, nil
}

// Reports the reason for fallback and its outcome without marking optimization as successful.
func handleOptimizationFallback(
	ctx context.Context,
	obs *observability.Client,
	taskID string,
	original *forwarding_plane.ForwardingPlaneModel,
	optimizationErr error,
) (*forwarding_plane.ForwardingPlaneModel, error) {
	logFallbackMessage(ctx, obs, true, fmt.Sprintf(
		"OaaS optimization unsuccessful for task %q: %v; attempting the default schedule instead", taskID, optimizationErr,
	))

	fallback, err := fallbackToDefaultSchedule(original)
	if err != nil {
		failure := fmt.Errorf("OaaS optimization was unsuccessful and default schedule fallback failed for task %q: %w", taskID, err)
		logFallbackMessage(ctx, obs, true, failure.Error())
		return nil, failure
	}

	logFallbackMessage(ctx, obs, false, fmt.Sprintf(
		"OaaS default schedule fallback succeeded for task %q; returning a forwarding-plane model with the default schedule, not an optimized result", taskID,
	))
	return fallback, nil
}

// Use the existing observability client, or the local log if it is unavailable.
func logFallbackMessage(ctx context.Context, obs *observability.Client, failed bool, message string) {
	if obs != nil {
		var err error
		if failed {
			err = obs.Error(ctx, message)
		} else {
			err = obs.Info(ctx, message)
		}
		if err == nil {
			return
		}
	}
	log.Print(message)
}

func fallbackToDefaultSchedule(
	original *forwarding_plane.ForwardingPlaneModel,
) (*forwarding_plane.ForwardingPlaneModel, error) {

	topoConfig, err := store.GetTopologyConfiguration(defaultSchedID)
	if err != nil {
		return nil, describeStoreError("could not retrieve the default schedule from the CNC store", err)
	}

	if topoConfig == nil {
		return nil, fmt.Errorf("default schedule is missing from the CNC store; no fallback configuration is available")
	}

	fallback, err := cloneFPM(original)
	if err != nil {
		return nil, fmt.Errorf("could not copy the original forwarding-plane model for the default schedule fallback: %w", err)
	}

	fallback.Configuration = topoConfig

	return fallback, nil
}

func createForwardingPlaneModel(
	ctx context.Context,
	obs *observability.Client,
) *forwarding_plane.ForwardingPlaneModel {
	//TODO: optimizer is not supposed to directly access the store,
	// it ask  "PE" and "RAE" for the necessary data as input

	// Get topology
	topology, err := store.GetTopology()
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed getting topology: %v",
				err,
			))
		}
		return nil
	}

	// Get current active configuration
	//TODO: this should be the current active configuration
	topoConfig, err := store.GetTopologyConfiguration(defaultSchedID)
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed getting current configuration: %v",
				err,
			))
		}
		return nil
	}

	//Get all streams from k/v store
	streams, err := store.GetStreams()
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed getting streams: %v",
				err,
			))
		}
		return nil
	}

	// Get all streamconfigurations from k/v store
	streamModels := []*forwarding_plane.StreamModel{}
	for _, stream := range streams {
		//ashaf-  match the existing configuration-store key format. Verification pending from Hamza/Jittin
		streamConfig, err := store.GetStreamConfiguration(stream.StreamId.String())
		if err != nil {
			//fmt.Printf("Failed getting stream configuration for stream %v: %v\n", stream.StreamId.AsKey(), err)
			if obs != nil {
				_ = obs.Error(ctx, fmt.Sprintf(
					"Failed getting stream configuration for stream %v: %v",
					stream.StreamId.AsKey(),
					err,
				))
			}
			streamConfig = &stream_config.StreamConfiguration{}
		}

		streamModels = append(streamModels, &forwarding_plane.StreamModel{
			Definition:    stream,
			Configuration: streamConfig,
		})
	}

	return &forwarding_plane.ForwardingPlaneModel{
		Topology:      topology,
		Configuration: topoConfig,
		Streams:       streamModels,
	}
}

// Reads default schedule config file and stores configuration for schedule in k/v store
func CreateDefaultSchedule(
	ctx context.Context,
	obs *observability.Client,
) error {
	// Read default schedule from file
	schedBytes, err := os.ReadFile(defaultSchedulePath)
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed reading default schedule from file: %v",
				err,
			))
		}
		return err
	}

	// Convert yaml bytes to json bytes
	jsonBytes, err := yaml.YAMLToJSON(schedBytes)
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed converting default schedule from YAML to JSON: %v",
				err,
			))
		}
		return err
	}

	// Intermediate representation of the YAML file.
	var config struct {
		GatingCycle    uint64 `json:"gating-cycle"`
		TrafficClasses []struct {
			Name            string `json:"name"`
			AssignedPortion uint64 `json:"assigned-portion"`
		} `json:"traffic-classes"`
	}

	if err := json.Unmarshal(jsonBytes, &config); err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed parsing schedule JSON: %v",
				err,
			))
		}
		return err
	}

	// Validate the configuration.
	if config.GatingCycle == 0 {
		err := fmt.Errorf("gating-cycle must be greater than zero")
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Invalid default schedule: %v",
				err,
			))
		}
		return err
	}

	var totalPortion uint64
	for _, tc := range config.TrafficClasses {
		totalPortion += tc.AssignedPortion
	}

	if totalPortion != 100 {
		err := fmt.Errorf(
			"traffic class assigned portions must add up to 100%%, got %d%%",
			totalPortion,
		)
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Invalid default schedule: %v",
				err,
			))
		}
		return err
	}

	// Map traffic class names to gate bit positions.
	trafficClassBits := map[string]uint{
		"isochronous":     0,
		"cyclic-sync":     1,
		"cyclic-async":    2,
		"alarms-events":   3,
		"config-diag":     4,
		"network-control": 5,
		"best-effort":     6,
	}

	defaultSched := &qbv.GateControlList{
		ScheduleId:  "default",
		BaseTime:    0,
		BaseTimeRef: qbv.TimestampReference_DEVICE_BOOT_TIME,
		CycleTime:   config.GatingCycle * 1_000_000, // ms -> ns
		AdminState:  qbv.AdminState_ENABLED,
		Description: "Default Qbv schedule",
		Entries:     make([]*qbv.GateControlEntry, 0, len(config.TrafficClasses)),
	}

	for index, tc := range config.TrafficClasses {
		bit, ok := trafficClassBits[tc.Name]
		if !ok {
			err := fmt.Errorf("unknown traffic class %q", tc.Name)
			if obs != nil {
				_ = obs.Error(ctx, fmt.Sprintf(
					"Invalid default schedule: %v",
					err,
				))
			}
			return err
		}

		// assigned-portion is a percentage of the gating cycle.
		//
		// Example:
		//   1 ms cycle * 30% = 300 us = 300,000 ns
		timeInterval := (config.GatingCycle * 1_000_000 * tc.AssignedPortion) / 100

		// Open only the gate belonging to this traffic class.
		//
		// Bit 0 = isochronous
		// Bit 1 = cyclic-sync
		// ...
		// Bit 6 = best-effort
		gateStates := []byte{
			1 << bit,
		}

		defaultSched.Entries = append(
			defaultSched.Entries,
			&qbv.GateControlEntry{
				Index:        uint32(index),
				TimeInterval: timeInterval,
				GateStates:   gateStates,
				Description:  tc.Name,
			},
		)
	}

	//write schedule to all configuration ports
	topoConfig := &topology_config.TopologyConfig{ConfigId: defaultSchedID}
	topology, err := store.GetTopology()
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed to retrieve topology for default schedule: %v",
				err,
			))
		}
		return fmt.Errorf("failed to retrieve topology: %v", err)
	}

	for _, node := range topology.GetNodes() {
		nodeConfig := &topology_config.NodeConfig{NodeId: node.Name}

		for _, port := range node.GetPorts() {
			portConfig := &topology_config.PortConfig{
				PortId: port.Id,
				Gcl:    defaultSched,
			}

			nodeConfig.PortConfigs = append(nodeConfig.PortConfigs, portConfig)
		}

		topoConfig.NodeConfigs = append(topoConfig.NodeConfigs, nodeConfig)
	}

	// Store schedule in k/v store
	err = store.StoreTopologyConfiguration(topoConfig)
	if err != nil {
		if obs != nil {
			_ = obs.Error(ctx, fmt.Sprintf(
				"Failed storing default schedule with ID %s: %v",
				defaultSchedID,
				err,
			))
		}
		return err
	}

	if obs != nil {
		_ = obs.Info(ctx, fmt.Sprintf(
			"Successfully stored default schedule with ID: %s",
			defaultSchedID,
		))
	}

	return nil
}
