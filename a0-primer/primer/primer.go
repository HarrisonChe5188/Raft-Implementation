// Package primer provides practice exercises to get you started with Go programming.
package primer

import (
	"sync"
	"time"
)

// SumFromFile should read a file with the given filename, and
// return the sum of all line-separated integers in the file.
func SumFromFile(filename string) (int, error) {
	// TODO: Your code here
	return 0, nil
}

// RunConcurrently should run the given function n times concurrently.
func RunConcurrently(n int, f func()) {
	// TODO: Your code here
}

// SafeIncrement should increment the given counter safely using a mutex.
func SafeIncrement(counter *int, mu *sync.Mutex) {
	// TODO: Your code here
}

// Ticker returns a channel that sends a signal every `d` duration.
func Ticker(d time.Duration) chan struct{} {
	// TODO: Your code here
	return nil
}
