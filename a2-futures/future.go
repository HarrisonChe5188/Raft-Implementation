// Package future provides a Future type that can be used to
// represent a value that will be available in the future.
package future

import (
	"net/rpc"
	"time"
	"strconv"
)

// WeatherDataResult be used in GetWeatherData.
type WeatherDataResult struct {
	Value interface{}
	Err   error
}

// TemperatureRequest represents an RPC request with a station ID
type TemperatureRequest struct {
	StationID string
}

// TemperatureResponse represents an RPC response with the temperature value
type TemperatureResponse struct {
	Temperature float64
}

type Future struct {
	result chan interface{}
}

func NewFuture() *Future {
	return &Future{
		result: make(chan interface{}, 1),
	}
}

func (f *Future) CompleteFuture(res interface{}) {
	f.result <- res
	f.CloseFuture()
}

func (f *Future) GetResult() interface{} {
	return <-f.result
}

func (f *Future) CloseFuture() {
	close(f.result)
}

// Wait waits for the first n futures to return or for the timeout to expire,
// whichever happens first.
func Wait(futures []*Future, n int, timeout time.Duration, filter func(interface{}) bool) []interface{} {
	// TODO: Your code here
	var length int = len(futures)
	results := make([]interface{}, 0, n)
	ch := make(chan interface{}, length)  // A channel to send completed futures through
	timer := time.NewTimer(timeout)  // Require a timer to judge when the timeout expires
	defer timer.Stop()	


	for i := 0; i < length; i++ {// We only want the first n futures, but we'll see if it's an issue.
		go func(f *Future) {
			result := futures[i].GetResult()  // Go routines to GetResult for each future and send them through the channel. 
			if filter != nil {
				if filter(result) { // Also realized we have to filter the result, hopefully this fixes teh bug
					ch <- result
				}
			} 
			
			ch <- result
			
		}(futures[i])
	}

	for i := 0; i < n; i++ { // N iterations as we only want the first n futures
		select {
		case res := <-ch:
			results = append(results, res)    // Append our futures result to the slice we want to return
			
		case <-timer.C:    // Just return what we have when we reach timeout
			return results
		}
	}
	
	return results
}

// User Defined Function Logic

// GetWeatherData implementation which immediately returns a Future.
func GetWeatherData(client *rpc.Client, id int) *Future {
	// TODO: Your code here
	future := NewFuture()
	go func() {
		request := TemperatureRequest{StationID: strconv.Itoa(id)} // Create request with station id (converting int id to str)
		var response TemperatureResponse 
		err := client.Call("WeatherService.GetTemperature", request, &response) // RPC call to retreive data, if there's error we will know and respond accordingly
		
		if err != nil { // If an erro occurs, complete the future with an err and nil val
			future.CompleteFuture(WeatherDataResult{Value: nil, Err: err})
			return 
		}

		future.CompleteFuture(WeatherDataResult{Value: response.Temperature, Err: nil})  //Case where future is completed succuccesffuly
	}()

	return future
}

// heatWaveWarning is the filter function for the received weatherData.
// Should be used to keep only temperatures > 35 degrees Celsius.
func heatWaveWarning(res interface{}) bool {
	// TODO: Your code here
	if data, ok := res.(WeatherDataResult); ok {
		if data.Err != nil { // Ignore data with errors
			return false 
		}
		if temp, ok := data.Value.(float64); ok {
			return temp > 35
		}
	}
	return false
}
