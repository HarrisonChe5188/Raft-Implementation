// Every executable Go Program should contain a package called main.
// This tells the Go compiler to compile the package into an executable
// program rather than a shared library.
package main

import (
	"cs351/a0-primer/primer" // Import our package "primer"
	"fmt"
	// commented out until needed for later tests
	 "sync"
	"time"
)

// The entry point of a Go program should be the main function of main package.
// When the executable is run, main() is automatically called.
// Uncomment each tests as you complete the relevant function.
// You should also create your own tests to ensure your code works as intended.
func main() {

	// SumFromFile test
	// sum, err := primer.SumFromFile("./data/numbers.txt")
	// if err != nil {
	// 	fmt.Println("Error:", err)
	// } else {
	// 	fmt.Printf("Welcome to CS%d!\n", sum)
	// }

	// RunConcurrently test

	//	primer.RunConcurrently(5, func() { time.Sleep(time.Second) })
	

	// SafeIncrement test
	
		// x := 0
		// mu := sync.Mutex{}
		// for i := 0; i < 100_000; i++ {
		// 	go func() {
		// 		primer.SafeIncrement(&x, &mu)
		// 	}()
		// }
		// time.Sleep(time.Second)                // Wait for all goroutines to finish.
		// fmt.Println("x should be 100,000:", x)
	

	// Ticker test
	
		// ticker := primer.Ticker(1 * time.Second)
		// for {
		// 	<-ticker
		// 	fmt.Println("Tick") // Should print "Tick" every second.
		// }
	
}
