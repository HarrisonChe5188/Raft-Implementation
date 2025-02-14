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
		case <-quit: // Quit
			return
		
		case <-ticker.C: // Tells us to reset and prep everythng for the next avg period of secs
			mu.Lock()
			
			if stationCount != 0 {
				out <- sum / float64(stationCount)
			} else {
				out <- math.NaN()
			}

			clusterID++
			currentClusterID++
			sum = 0.0
			stationCount = 0
			flag = true
			mu.Unlock()

		default: // Default case of recieving temps from stations and then adding them to the count for later use
			if flag {
				for i := 0 ; i < k; i++{
					wg.Add(1)
					go callStationsMutex(i, &sum, &stationCount, clusterID, &currentClusterID, &mu, client)	// Calls and sums up the temps
				}
			}
			flag = false
		}
	}
}

func callStationsMutex(stationID int, sum *float64, stationCount *int, clusterID int64, currentClusterID *int64, mu *sync.Mutex, client *rpc.Client){
	temp, err := GetWeatherData(client, stationID)
	(mu).Lock()
	if (err ==  nil && *currentClusterID == clusterID){
		*sum += temp
		*stationCount++
	}
	(mu).Unlock()
}



