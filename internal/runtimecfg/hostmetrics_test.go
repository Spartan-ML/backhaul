package runtimecfg

import "testing"

func TestCounterRatioComputesIntervalRates(t *testing.T) {
	rate, samples, valid := counterRatio(13, 120, 3, 100)
	if !valid || samples != 20 || rate != 0.5 {
		t.Fatalf("counter ratio = rate %v, samples %d, valid %v; want 0.5/20/true", rate, samples, valid)
	}
}

func TestCounterRatioTreatsCounterResetAsUnknown(t *testing.T) {
	if rate, samples, valid := counterRatio(2, 10, 5, 100); valid || rate != 0 || samples != 0 {
		t.Fatalf("counter reset produced a rate: %v, samples %d, valid %v", rate, samples, valid)
	}
}

func TestCounterRatioRequiresTrafficInInterval(t *testing.T) {
	if rate, samples, valid := counterRatio(10, 100, 10, 100); valid || rate != 0 || samples != 0 {
		t.Fatalf("zero-traffic interval produced a rate: %v, samples %d, valid %v", rate, samples, valid)
	}
}
