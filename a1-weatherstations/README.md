# Assignment 1: Weather Stations

**Due: Fri, Feb 14**

Please make sure to regularly commit and push your work to gitlab.
As with all assignments in this course, 10% of the grade will come from the quality of your git commit history.

# GetWeatherData

WeatherStation is a service that provides temperature readings for weather stations across the world. Since these stations are distributed globally, the service may take some time to respond or may not respond at all.

Your first task is to implement the `GetWeatherData` function in [weather_client.go](weather_client.go). This function should make an RPC request to the `GetTemperature` method of the `WeatherService` RPC service, and return the temperature reading as a float64. Refer to Go's [RPC package documentation](https://pkg.go.dev/net/rpc) for details on usage.

The RPC call to `WeatherService` should include the station ID passed to the `GetWeatherData` function. In case any server errors are encountered, `GetWeatherData` should respond with a `math.NaN()` instead of a float value.

For this task, we provide a `weather_server.go` implementation to help you test your code.

#### To test your code:
- First, start the `WeatherService` server. Leave this window open while testing your code.
```bash
go run weather_server/weather_server.go
```

-  In another terminal window, run `weather_client.go` to test your implementation.
```bash
go run weather_client.go
```

The output should look something like:
```bash
2025/02/03 13:55:31 Temperature:  -27.9
```

# Aggregator

There are `k` weather stations around the world. Your second task is to compute the current average temperature across these stations every `averagePeriod` seconds. 

However, as mentioned, the weather station may take some time to respond or may not respond at all. Compute the average temperature for the weather stations that do respond, ensuring the entire calculation is completed within `averagePeriod` seconds, and send the result to the `out` channel every `averagePeriod` seconds. Your implementation should also gracefully handle shutdown requests from the `quit` channel, i.e. it should terminate immediately upon receiving a signal on the `quit` channel.

<u>**Late responses should be ignored instead of included in the next batch.**</u>

If a batch contains zero observations, return NAN (this is the default behavior of floating point division by zero in Go).

You will be implementing **two** distinct solutions to this problem.

1. **Channel-based solution:** Your first implementation should exclusively utilize channels. In this approach, the use of mutexes or locks is not permitted.
2. **Mutex-based solution:** For your second implementation, you should modify your approach to instead rely on mutexes for managing concurrency.

## Testing your code

We've provided a set of unit tests in the [weatherstation_test.go](weatherstation_test.go) file that you can use to test your code. The tests mock the weather station responses. You can run them using the following command in the `a1-weatherstations` directory: 

```bash
go test -v -race
```

## Submission

Upload the `weather_client.go`, `channel_aggregator.go`, and `mutex_aggregator.go` files to Gradescope. Please do not change any of the function signatures or the package definition, or the autograder may fail to run.