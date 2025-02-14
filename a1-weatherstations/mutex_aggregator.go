package main

import (
	"sync"
	"net/rpc"
	"time"
)

// Mutex-based aggregator that reports the global average temperature periodically
//
// Report the average temperature across all k weather stations every averagePeriod
// second by sending it to the out channel. The aggregator should terminate upon
// receiving a signal on the quit channel.
//
// Note! To receive credit, mutexAggregator must implement a mutex based solution.
func mutexAggregator(
	k int,
	averagePeriod float64,
	out chan float64,
	quit chan struct{},
	client *rpc.Client,
) {
	ticker := time.NewTicker(time.Duration(averagePeriod * float64(time.Second)))
	sum := 0.0
	stationCount := 0 // Num of stations in a cluster
	clusterID := 0
	var mu sync.Mutex
	var wg sync.WaitGroup

	for {
		select {
		case <-quit:
			return
		case <-ticker.C
		
		}
	}

}
