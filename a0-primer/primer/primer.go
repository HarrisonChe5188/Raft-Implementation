// Package primer provides practice exercises to get you started with Go programming.
package primer

import (
	"sync"
	"time"
	"fmt"
	"bufio"
	"os"
	"strconv"
	"log"
	
)

// SumFromFile should read a file with the given filename, and
// return the sum of all line-separated integers in the file.
func SumFromFile(filename string) (int, error) {
	// TODO: Your code here
	// open the file
	file, err := os.Open(filename) 
    if err != nil { 
        log.Fatalf("failed to open") 
  
    } 
	defer file.Close()

	sum := 0
	// scan the file
	scanner := bufio.NewScanner(file)  
    for scanner.Scan() { 
		line := scanner.Text()
		// convert each int string to an integer
		num, err := strconv.Atoi(line)
		if err != nil {
			return 0, fmt.Errorf("failed to convert: %w", err)
		}
		sum += num
    } 
	return sum, nil
}

// RunConcurrently should run the given function n times concurrently.
func RunConcurrently(n int, f func()) {
	// TODO: Your code here
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f()
		}()
	}

	wg.Wait()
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
