package main

import (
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
	
	go callStations(k, client, responsesChannel, clusterID) // Calls stations to output temp

	for {
		select {
		case <-quit:
			return // Exit immediately on quit signal

		case <-ticker.C: // Spit out the average and prep for the next cluster
			if stationCount != 0 {
				out <- sum / float64(stationCount)
			} else {
				out <- math.NaN()
			}
			clusterID++
			sum = 0.0
			stationCount = 0
			go callStations(k, client, responsesChannel, clusterID)

		case stationData := <-responsesChannel: // Add to the temp sum whenever the channel recieves data
			if stationData.clusterID == clusterID {
				sum += stationData.temp
				stationCount++
			} 	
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