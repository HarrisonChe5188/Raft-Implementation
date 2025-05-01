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

// TxnArgs is used to store the state of a transaction
type TxnArgs struct {
    State        TransactionState
	Keys         []string
	ReadValues   map[string]interface{}
}

// Common args struct because RPCs generally have the transaction ID as their only argument
type RPCArgs struct {
	Tid int
}

type PrepareReply struct {
	// Your fields here
	Relevant bool // server has operations for this TID
	VoteYes  bool // true = lock‐acquire succeeded
	Keys     []string
}

type QueryReply struct {
	// Your fields here
	Tid        int
	VoteYes    bool
	VotedNo    bool
	PreCommitted bool
	Committed  bool
	Transactions map[int]TransactionInfo
}

type CommitReply struct {
	// Your fields here
	ReadVal map[string]interface{}
}

// Used by Coordinator to reply to client
type ResponseMsg struct {
	tid        int
	committed  bool
	readValues map[string]interface{}
}