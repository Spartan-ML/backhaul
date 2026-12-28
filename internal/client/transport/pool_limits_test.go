package transport

import "testing"

func TestPoolCanGrowHonorsHardLimit(t *testing.T) {
	if !poolCanGrow(maxDynamicPoolConnections - 1) {
		t.Fatal("pool should be allowed to grow below the maximum")
	}
	if poolCanGrow(maxDynamicPoolConnections) {
		t.Fatal("pool should not grow at or beyond the maximum")
	}
}
