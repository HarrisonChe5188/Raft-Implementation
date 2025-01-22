# Assignment 0: Go Primer

**Due: Fri, Jan 31**

Please make sure to regularly commit and push your work to gitlab.
As with all assignments in this course, 10% of the grade will come from the quality of your git commit history.

## Introduction

This assignment is designed to get you familiar with Go, and consists of a series of simple exercises outlined below. You will need to complete the exercises by implementing the corresponding functions in `primer.go` marked with `TODO`.

You should look up what you need to know for each exercise. We recommend either of the following official Go step-by-step tutorials as resources: [Go by Example](https://gobyexample.com) and [A Tour of Go](https://go.dev/tour/list) (and [Effective Go](https://go.dev/doc/effective_go) as a more advanced resource).

We recommend that you do not use AI tools for this assignment. These exercises should be trivial to complete with the resources provided and introduce concepts you will need to comprehend thoroughly. If you do not leave this assignment with an understanding of these concepts, you will struggle with the later assignments in the course.

## Exercises

### 1. Reading from a file

Implement the function `SumFromFile` that reads the contents of a given file and return the sum of all line-separated integers in the file.

You can use the following code to test your implementation:

```go
sum, err := SumFromFile("../data/numbers.txt")
if err != nil {
    fmt.Println("Error:", err)
} else {
    fmt.Printf("Welcome to CS%d!\n", sum)
}
```

You should see the output `Welcome to CS351!`.

### 2. Concurrent function calls

Implement the function `RunConcurrently` that takes a function and a number of times to run it concurrently. You should be able to use `RunConcurrently` such that the following code, which calls `sleep(1)` 5 times, executes in less than a second:

```go
RunConcurrently(5, func() { time.Sleep(time.Second) })
```

As a bonus, consider the following code. What output do you expect to see? Is this what happens when you run it?
```go
package main

import (
    "fmt"
    "time"
)

func delayedHello() {
    time.Sleep(time.Second)
    fmt.Println("Hello, World!")
}

func main() {
    RunConcurrently(2, delayedHello)
}
```

### 3. Thread-safe increment

Consider the following code snippet:

```go
x := 0
for i := 0; i < 100_000; i++ {
    go func() {
        y := x
        y = y + 1
        x = y
    }()
}
time.Sleep(time.Second) // Wait for all goroutines to finish.
fmt.Println("x should be 100,000:", x) // What will this print?
```

Understand the output of the code snippet and what it means to be "thread-safe," and then implement the function `SafeIncrement` that increments a given counter in a thread-safe manner using a mutex. The value of the counter in the equivalent code using `SafeIncrement` should be 100,000.

### 4. Implementing a ticker

Implement the function `Ticker` that takes a duration and returns a channel, which periodically sends a signal at the specified interval. You may not use the `time` package's `Ticker` or `time.Tick` for this exercise.

You can use the following code to test your implementation:

```go
ticker := Ticker(1 * time.Second)
for {
    <-ticker
    fmt.Println("Tick") // Should print "Tick" every second.
}
```

## Running your code

We've provided a [main.go](main.go) file that you can use to test your code. You can run it using the following command:

```bash
go run a0-primer/main.go
```

## Submission

Upload the `primer.go` file to Gradescope. Please do not change any of the function signatures or the package definition, or the autograder may fail to run.

Note that Gradescope is only for submitting your code – you will not see the autograder results until after the deadline, so make sure to test your code thoroughly before submitting.