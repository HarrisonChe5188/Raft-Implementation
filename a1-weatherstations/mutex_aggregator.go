package main

import (
	"net/rpc"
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
	// TODO: Your code here.
}
