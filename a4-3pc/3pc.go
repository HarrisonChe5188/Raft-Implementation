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
    State	      TransactionState
    Keys       	[]string
    ReadValues	 map[string]interface{}
}

// Common args struct because RPCs generally have the transaction ID as their only argument
type RPCArgs struct {
    Tid int
}

type PrepareReply struct {
    Relevant bool   // server has operations for this TID
    VoteYes  bool   // true = lock‐acquire succeeded
    Keys     []string
}

type QueryReply struct {
    Transactions map[int]TransactionInfo // TransactionID → TransactionInfo
}

type CommitReply struct {
    ReadValues map[string]interface{} // Values read during the transaction
}

// Used by Coordinator to reply to client
type ResponseMsg struct {
    tid        int                    // Transaction ID
    committed  bool                   // Whether the transaction was committed
    readValues map[string]interface{} // Values read during the transaction
}

// TransactionInfo represents the state of a transaction
type TransactionInfo struct {
    State      TransactionState
    Keys       []string
    ReadValues map[string]interface{}
}