package internalOptimizer

import (
	"context"
	"time"

	"OpenCNC/common/observability"
	observabilityv1 "OpenCNC/common/structures/logging"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// oaasTimingRecorder buffers stage times and response sizes until the
// in-scope optimization call has finished. Kafka publishing is not part of
// the measured operations.
type oaasTimingRecorder struct {
	obs     *observability.Client
	runID   string
	jobID   string
	samples []oaasTimingSample
}

type oaasTimingSample struct {
	name   string
	end    time.Time
	value  float64
	unit   string
	status string
}

func newOAASTimingRecorder(obs *observability.Client) *oaasTimingRecorder {
	if obs == nil {
		return nil
	}
	return &oaasTimingRecorder{obs: obs, runID: uuid.NewString()}
}

func (r *oaasTimingRecorder) recordStageTiming(metricName string, startedAt time.Time, success bool) {
	if r == nil {
		return
	}
	finishedAt := time.Now()
	status := "success"
	if !success {
		status = "failed"
	}
	r.samples = append(r.samples, oaasTimingSample{
		name:   metricName,
		end:    finishedAt,
		value:  float64(finishedAt.Sub(startedAt)) / float64(time.Millisecond),
		unit:   "ms",
		status: status,
	})
}

func (r *oaasTimingRecorder) recordBodySize(metricName string, size int) {
	if r == nil {
		return
	}
	r.samples = append(r.samples, oaasTimingSample{
		name:   metricName,
		end:    time.Now(),
		value:  float64(size),
		unit:   "bytes",
		status: "success",
	})
}

// publish schedules one bounded, best-effort delivery attempt for all stages.
// The snapshot avoids races with the finished request and does not hold up the
// FPM return while Kafka is unavailable. Delivery must still be verified.
func (recorder *oaasTimingRecorder) publishTimingsAsync() <-chan struct{} {
	done := make(chan struct{})
	if recorder == nil || recorder.obs == nil || len(recorder.samples) == 0 {
		close(done)
		return done
	}
	samples := append([]oaasTimingSample(nil), recorder.samples...)
	obs, runID, jobID := recorder.obs, recorder.runID, recorder.jobID
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, sample := range samples {
			if ctx.Err() != nil {
				return
			}
			attributes := map[string]string{
				"run_id":       runID,
				"stage_status": sample.status,
			}
			if sample.name == "oaas_request_build_ms" {
				attributes["build_status"] = sample.status
			}
			if jobID != "" {
				attributes["job_id"] = jobID
			}
			_ = obs.MetricAt(
				ctx,
				timestamppb.New(sample.end),
				observabilityv1.Severity_SEVERITY_INFO,
				sample.name,
				observabilityv1.MetricType_METRIC_TYPE_GAUGE,
				sample.value,
				sample.unit,
				attributes,
			)
		}
	}()
	return done
}
