package main

import (
	"fmt"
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
	ticker := time.NewTicker(time.Duration(averagePeriod * float64(time.Second)))

	for {
		select {
		case <-quit:
			return // Exit immediately on quit signal
		case <-ticker.C:
			var wg sync.WaitGroup
			responses := make(chan float64, k) // Buffered channel to avoid blocking goroutines

			// Launch goroutines to fetch temperatures
			for i := 0; i < k; i++ {
				wg.Add(1)
				go func(stationID int) {
					defer wg.Done()
				
					temp, err := GetWeatherData(client, stationID)
					fmt.Println(temp)

					if err == nil {
						responses <- temp
					} 
				}(i)
			}

			// Close `responses` once all goroutines complete
			go func() {
				wg.Wait()
				close(responses)
			}()

			// Compute the average temperature
			sum, count := 0.0, 0
			for temp := range responses {
				sum += temp
				count++
				fmt.Println(sum)
				fmt.Println(count)
			}

			if count > 0 {
				out <- sum / float64(count)
			} else {
				out <- math.NaN()
			}
		}
	}
}