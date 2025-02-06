package main

import (
	"log"
	"math"
	"net/rpc"
	"time"
)

// Channel-based aggregator that reports the global average temperature periodically
//
// Report the average temperature across all k weather stations every averagePeriod
// second by sending it to the out channel. The aggregator should terminate upon
// receiving a signal on the quit channel.
//
// Note! To receive credit, channelAggregator must not use mutexes.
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
			return
		case <-ticker.C:
			tempChan := make(chan float64, k)
			for i := 1; i <= k; i++ {
				go func(stationID int) {
					if temp, err := GetWeatherData(client, stationID); err == nil {
						tempChan <- temp
					}
				}(i)
			}

			// Collect results with a timeout
			time.Sleep(time.Duration(averagePeriod) * time.Second)
			close(tempChan) // Close the channel after waiting

			var sum float64
			var count int
			for temp := range tempChan {
				sum += temp
				count++
			}

			if count > 0 {
				out <- sum / float64(count)
			} else {
				out <- math.NaN()
			}
		}
	}
}