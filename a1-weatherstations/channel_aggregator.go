package main

import (
	"fmt"
	"math"
	"net/rpc"
	"time"
)

func channelAggregator(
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

	responsesChannel := make(chan struct {
        temp float64
        err  error
        clusterID int
    })
	
	go callStations(k, client, responsesChannel, clusterID)

	for {
		select {
		case <-quit:
			return // Exit immediately on quit signal
		case <-ticker.C:
			
		}
	}
}

func callStations(k int, client *rpc.Client, responsesChannel chan struct{temp float64; err error; clusterID int}, clusterID int) {
	for i := 0; i < k; i++ {
		go func(stationID int) {
			temp, err := GetWeatherData(client, stationID)
			if err == nil {
				responsesChannel <- struct {
					temp float64
					err error
					clusterID int
				}{temp, err, clusterID}
			} 
		}(i)
	}
}