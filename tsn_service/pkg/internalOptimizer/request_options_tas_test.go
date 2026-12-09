package internalOptimizer

import "testing"

func TestBuildRequestOptions(t *testing.T) {
	for _, mechanism := range []string{"CBS", "TAS", "FRER"} {
		t.Run(mechanism, func(t *testing.T) {
			t.Setenv("OAAS_MECHANISM", mechanism)

			options, err := buildRequestOptions(nil, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(options.Mechanisms) != 1 {
				t.Fatalf("expected one mechanism, got %d", len(options.Mechanisms))
			}
			m := options.Mechanisms[0]
			if m.Name != mechanism {
				t.Fatalf("expected %s, got %q", mechanism, m.Name)
			}
			if mechanism == "CBS" {
				if m.Constraints["maxBestEffortFrameSizeBytes"] != defaultMaxBestEffortFrameSizeBytes {
					t.Fatalf("incorrect CBS constraints: %v", m.Constraints)
				}
			} else if len(m.Constraints) != 0 {
				t.Fatalf("unexpected mechanism constraints: %v", m.Constraints)
			}
		})
	}
}

func TestBuildRequestOptionsMissingMechanism(t *testing.T) {
	for _, value := range []string{"", "   "} {
		t.Setenv("OAAS_MECHANISM", value)
		if _, err := buildRequestOptions(nil, false); err == nil {
			t.Fatalf("expected missing mechanism error for %q", value)
		}
	}
}
