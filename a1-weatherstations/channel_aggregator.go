package main

import (
	"math"
	"net/rpc"
	"sync"
	"time"
)

func channelAggregator(
	k int,
	averagePeriod float64,
	out chan float64,
	quit chan struct{},
	client *rpc.Client,
) {
	ticker := time.NewTicker(time.Duration(averagePeriod) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-quit:
			return // Exit immediately on quit signal
		case <-ticker.C:
			
	}
}
