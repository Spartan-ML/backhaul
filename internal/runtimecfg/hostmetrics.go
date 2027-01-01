package runtimecfg

import (
	"math"
	"sync"

	gopsutilcpu "github.com/shirou/gopsutil/v4/cpu"
	gopsutilmem "github.com/shirou/gopsutil/v4/mem"
	gopsutilnet "github.com/shirou/gopsutil/v4/net"
)

// HostMetrics contains system-wide resource and kernel-network measurements.
// Validity flags distinguish unsupported or unavailable counters from zero.
type HostMetrics struct {
	HostCPUPercent        float64 `json:"host_cpu_percent,omitempty"`
	HostCPUValid          bool    `json:"host_cpu_valid"`
	HostMemoryUsedPercent float64 `json:"host_memory_used_percent,omitempty"`
	HostMemoryValid       bool    `json:"host_memory_valid"`
	TCPRetransmitRate     float64 `json:"tcp_retransmit_rate,omitempty"`
	TCPRetransmitValid    bool    `json:"tcp_retransmit_valid"`
	TCPOutSegments        uint64  `json:"tcp_out_segments,omitempty"`
	InterfaceDropRate     float64 `json:"interface_drop_rate,omitempty"`
	InterfaceDropValid    bool    `json:"interface_drop_valid"`
	InterfacePackets      uint64  `json:"interface_packets,omitempty"`
}

type hostNetworkCounters struct {
	tcpRetransmits   uint64
	tcpOutSegments   uint64
	interfaceDrops   uint64
	interfacePackets uint64
}

// hostMetricsSampler reads system-wide counters. Counter deltas are kept per
// runtime manager so resets or unavailable platform APIs never look like zero
// packet loss.
type hostMetricsSampler struct {
	mu sync.Mutex

	previousTCP          hostNetworkCounters
	previousInterface    hostNetworkCounters
	hasTCPBaseline       bool
	hasInterfaceBaseline bool
	hasCPUBaseline       bool
}

func (s *hostMetricsSampler) sample() HostMetrics {
	if s == nil {
		return HostMetrics{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var metrics HostMetrics
	if values, err := gopsutilcpu.Percent(0, false); err == nil && len(values) > 0 {
		// The first zero-interval call establishes gopsutil's CPU baseline.
		// Do not expose that baseline as a valid zero-load measurement.
		if s.hasCPUBaseline && !math.IsNaN(values[0]) && !math.IsInf(values[0], 0) && values[0] >= 0 && values[0] <= 100 {
			metrics.HostCPUPercent = values[0]
			metrics.HostCPUValid = true
		}
		s.hasCPUBaseline = true
	}
	if memory, err := gopsutilmem.VirtualMemory(); err == nil &&
		!math.IsNaN(memory.UsedPercent) && !math.IsInf(memory.UsedPercent, 0) &&
		memory.UsedPercent >= 0 && memory.UsedPercent <= 100 {
		metrics.HostMemoryUsedPercent = memory.UsedPercent
		metrics.HostMemoryValid = true
	}

	if current, ok := readTCPHostCounters(); ok {
		if s.hasTCPBaseline {
			rate, packets, valid := counterRatio(
				current.tcpRetransmits, current.tcpOutSegments,
				s.previousTCP.tcpRetransmits, s.previousTCP.tcpOutSegments,
			)
			if valid {
				metrics.TCPRetransmitRate = rate
				metrics.TCPOutSegments = packets
				metrics.TCPRetransmitValid = true
			}
		}
		s.previousTCP = current
		s.hasTCPBaseline = true
	}

	if current, ok := readInterfaceHostCounters(); ok {
		if s.hasInterfaceBaseline {
			rate, packets, valid := counterRatio(
				current.interfaceDrops, current.interfacePackets,
				s.previousInterface.interfaceDrops, s.previousInterface.interfacePackets,
			)
			if valid {
				metrics.InterfaceDropRate = rate
				metrics.InterfacePackets = packets
				metrics.InterfaceDropValid = true
			}
		}
		s.previousInterface = current
		s.hasInterfaceBaseline = true
	}
	return metrics
}

func readTCPHostCounters() (hostNetworkCounters, bool) {
	counters, err := gopsutilnet.ProtoCounters([]string{"tcp"})
	if err != nil {
		return hostNetworkCounters{}, false
	}
	for _, counter := range counters {
		if counter.Protocol != "tcp" {
			continue
		}
		retransmits, retransmitsOK := counter.Stats["RetransSegs"]
		outSegments, outSegmentsOK := counter.Stats["OutSegs"]
		if !retransmitsOK || !outSegmentsOK || retransmits < 0 || outSegments < 0 {
			return hostNetworkCounters{}, false
		}
		return hostNetworkCounters{
			tcpRetransmits: uint64(retransmits),
			tcpOutSegments: uint64(outSegments),
		}, true
	}
	return hostNetworkCounters{}, false
}

func readInterfaceHostCounters() (hostNetworkCounters, bool) {
	counters, err := gopsutilnet.IOCounters(false)
	if err != nil || len(counters) == 0 {
		return hostNetworkCounters{}, false
	}
	var drops, packets uint64
	for _, counter := range counters {
		if ^uint64(0)-counter.Dropin < counter.Dropout ||
			^uint64(0)-counter.PacketsRecv < counter.PacketsSent {
			return hostNetworkCounters{}, false
		}
		dropCount := counter.Dropin + counter.Dropout
		packetCount := counter.PacketsRecv + counter.PacketsSent
		if ^uint64(0)-drops < dropCount || ^uint64(0)-packets < packetCount {
			return hostNetworkCounters{}, false
		}
		drops += dropCount
		packets += packetCount
	}
	return hostNetworkCounters{
		interfaceDrops:   drops,
		interfacePackets: packets,
	}, true
}

func counterRatio(currentNumerator, currentDenominator, previousNumerator, previousDenominator uint64) (float64, uint64, bool) {
	if currentNumerator < previousNumerator || currentDenominator < previousDenominator {
		return 0, 0, false
	}
	numeratorDelta := currentNumerator - previousNumerator
	denominatorDelta := currentDenominator - previousDenominator
	if denominatorDelta == 0 {
		return 0, 0, false
	}
	return float64(numeratorDelta) / float64(denominatorDelta), denominatorDelta, true
}
