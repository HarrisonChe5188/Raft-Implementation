package main

import (
	"sync"
	"net/rpc"
	"time"
	"math"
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
	stationCount := 0 
	var clusterID int64 = 0
	var currentClusterID int64 = 0
	var flag bool = true

	var mu sync.Mutex
	var wg sync.WaitGroup

	for {
		select {
		case <-quit:
			return
		case <-ticker.C:
			mu.Lock()
			if stationCount != 0 {
				out <- sum / float64(stationCount)
			} else {
				out <- math.NaN()
			}
			clusterID++
			currentClusterID++
			sum = 0.0
			flag = true
			stationCount = 0
			mu.Unlock()

		
}



