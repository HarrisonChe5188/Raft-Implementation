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
	Relevant bool // server has operations for this TID
	VoteYes  bool // true = lock‐acquire succeeded
}

type QueryReply struct {
	// Your fields here
	Transactions map[int]TransactionState // server’s known state per TID    
}

type CommitReply struct {
	// Your fields here
	ReadValues map[string]interface{}
}
