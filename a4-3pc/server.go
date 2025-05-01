package commit

import (
	"sync"
)


type StoreItem struct {
	value interface{}
	lock  sync.RWMutex
	// Any extra fields here
}

type Server struct {
	mu               sync.Mutex
	store            map[string]*StoreItem
	// Your fields here
	transactions     map[int]TransactionState
	lockedReadKeys   map[int][]string
	lockedWriteKeys  map[int][]string
	writeLog         map[int]map[string]interface{}
	readLog          map[int]map[string]interface{}
}

// Prepare handler
//
// This function should:
// 1. Attempt to obtain locks for the given transaction
// 2. If this succeeds, vote Yes
// 3. If this fails, release any obtained locks and vote No
func (sv *Server) Prepare(args *RPCArgs, reply *PrepareReply) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()

    tid := args.Tid
	// Check if the transaction is already in progress
    if state, seen := sv.transactions[tid]; seen {
        reply.Relevant = (state != stateOperations)
        reply.VoteYes = (state == stateVotedYes || state == statePreCommitted)
        return
    }

    readKeys := make([]string, 0)
	// Check if the transaction has any read logs
    if rl, ok := sv.readLog[tid]; ok {
        for k := range rl {
            readKeys = append(readKeys, k)
        }
    }
    writeKeys := make([]string, 0)
	// Check if the transaction has any write logs
    if wl, ok := sv.writeLog[tid]; ok {
        for k := range wl {
            writeKeys = append(writeKeys, k)
        }
    }
	// If there are no read or write logs, vote yes
    if len(readKeys)+len(writeKeys) == 0 {
        reply.Relevant = false
        reply.VoteYes = true
        return
    }

    lockedR := make([]string, 0, len(readKeys))
	// Attempt to lock all read keys
    for _, k := range readKeys {
        ok := sv.store[k].lock.TryRLock()
        if !ok {
            for _, rr := range lockedR {
                sv.store[rr].lock.RUnlock()
            }
            reply.Relevant = true
            reply.VoteYes = false
            sv.transactions[tid] = stateVotedNo
            return
        }
        lockedR = append(lockedR, k)
    }
    sv.lockedReadKeys[tid] = lockedR

    lockedW := make([]string, 0, len(writeKeys))
	// Attempt to lock all write keys
    for _, k := range writeKeys {
        ok := sv.store[k].lock.TryLock()
        if !ok {
            for _, rr := range lockedR {
                sv.store[rr].lock.RUnlock()
            }
            for _, ww := range lockedW {
                sv.store[ww].lock.Unlock()
            }
            reply.Relevant = true
            reply.VoteYes = false
            sv.transactions[tid] = stateVotedNo
            return
        }
        lockedW = append(lockedW, k)
    }
    sv.lockedWriteKeys[tid] = lockedW
	// If all locks are acquired, vote yes
    sv.transactions[tid] = stateVotedYes
    reply.Relevant = true
    reply.VoteYes = true
}

// Abort handler
//
// This function should abort the given transaction
// Make sure to release any held locks
func (sv *Server) Abort(args *RPCArgs, _ *struct{}) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()
    tid := args.Tid
    for _, k := range sv.lockedWriteKeys[tid] {
        sv.store[k].lock.Unlock()
    }
    for _, k := range sv.lockedReadKeys[tid] {
        sv.store[k].lock.RUnlock()
    }
	// Delete the transaction from the logs
	// and the locked keys
    delete(sv.lockedWriteKeys, tid)
    delete(sv.lockedReadKeys, tid)
    delete(sv.writeLog, tid)
    delete(sv.readLog, tid)
    sv.transactions[tid] = stateAborted
}

// Query handler
//
// This function should reply with information about all known transactions
func (sv *Server) Query(_ struct{}, reply *QueryReply) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()
    reply.Transactions = make(map[int]TransactionInfo)
	// Iterate over all transactions
	// and add them to the reply
    for tid, st := range sv.transactions {
        reply.Transactions[tid] = TransactionInfo{
            State: st,
        }
    }
}

// PreCommit handler
//
// This function should confirm that the server is ready to commit
// Hint: the protocol tells us to always just acknowledge preCommit,
// so there isn't too much to do here
func (sv *Server) PreCommit(args *RPCArgs, _ *struct{}) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()
    sv.transactions[args.Tid] = statePreCommitted
}

// Commit handler
//
// This function should actually apply the logged operations
// Make sure to release any held locks
func (sv *Server) Commit(args *RPCArgs, reply *CommitReply) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()
    tid := args.Tid
	// Check if the transaction is already committed
    if wl, ok := sv.writeLog[tid]; ok {
        for k, v := range wl {
            item, exists := sv.store[k]
            if !exists {
                item = &StoreItem{}
                sv.store[k] = item
            }
            item.value = v
        }
    }

    reply.ReadValues = make(map[string]interface{})
	// Check if the transaction has any read logs
	// and add them to the reply
    if rl, ok := sv.readLog[tid]; ok {
        for k, v := range rl {
            reply.ReadValues[k] = v
        }
    }

    for _, k := range sv.lockedWriteKeys[tid] {
        sv.store[k].lock.Unlock()
    }
    for _, k := range sv.lockedReadKeys[tid] {
        sv.store[k].lock.RUnlock()
    }
    delete(sv.lockedWriteKeys, tid)
    delete(sv.lockedReadKeys, tid)
    delete(sv.writeLog, tid)
    delete(sv.readLog, tid)

    sv.transactions[tid] = stateCommitted
}

// Get
//
// This function should log a Get operation
func (sv *Server) Get(tid int, key string) {
	// Your code here

    sv.mu.Lock()
    defer sv.mu.Unlock()
	// Check if the transaction is already in progress
    if _, ok := sv.readLog[tid]; !ok {
        sv.readLog[tid] = make(map[string]interface{})
    }
    item := sv.store[key]
    item.lock.RLock()
    val := item.value
    item.lock.RUnlock()
    sv.readLog[tid][key] = val
}

// Set
//
// This function should log a Set operation
func (sv *Server) Set(tid int, key string, value interface{}) {
	// Your code here
    sv.mu.Lock()
    defer sv.mu.Unlock()
	// Check if the transaction is already in progress
    if _, ok := sv.writeLog[tid]; !ok {
        sv.writeLog[tid] = make(map[string]interface{})
    }
    sv.writeLog[tid][key] = value
}

// Initialize new Server
//
// keys is a slice of the keys that this server is responsible for storing
func MakeServer(keys []string) *Server {

    sv := &Server{
        store:           make(map[string]*StoreItem),
        transactions:    make(map[int]TransactionState),
        lockedReadKeys:  make(map[int][]string),
        lockedWriteKeys: make(map[int][]string),
        writeLog:        make(map[int]map[string]interface{}),
        readLog:         make(map[int]map[string]interface{}),
    }
    for _, k := range keys {
        sv.store[k] = &StoreItem{}
    }
    return sv
}
