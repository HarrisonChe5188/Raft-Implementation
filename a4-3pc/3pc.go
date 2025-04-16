package commit

// ------------------------------------------
//                  COMMON
// ------------------------------------------

type TransactionState int

const (
	stateOperations TransactionState = iota
	stateVotedNo
	stateVotedYes
	statePreCommitted
	stateAborted
	stateCommitted
)

// Common args struct because RPCs generally have the transaction ID as their only argument
type RPCArgs struct {
	Tid int
}

type PrepareReply struct {
	// Your fields here
}

type QueryReply struct {
	// Your fields here
}

type CommitReply struct {
	// Your fields here
}
