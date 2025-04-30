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
	mu    sync.Mutex
	store map[string]*StoreItem
	// Your fields here
	transactions map[int]TransactionState        // tid → state
	lockedKeys   map[int][]string                // tid → keys locked
	writeLog     map[int]map[string]interface{}  // tid → key→newValue
	readLog      map[int]map[string]interface{}  // tid → key→readValue
}

// Prepare handler
//
// This function should:
// 1. Attempt to obtain locks for the given transaction
// 2. If this succeeds, vote Yes
// 3. If this fails, release any obtained locks and vo te No
func (sv *Server) Prepare(args *RPCArgs, reply *PrepareReply) {
	// Your code here
	sv.mu.Lock()
	defer sv.mu.Unlock()

	tid := args.Tid
	// collect keys to lock (union of readLog & writeLog)
	keys := map[string]struct{}{}
	if rl, ok := sv.readLog[tid]; ok {
		for k := range rl { keys[k] = struct{}{} }
	}
	if wl, ok := sv.writeLog[tid]; ok {
		for k := range wl { keys[k] = struct{}{} }
	}
	if len(keys)==0 {
		// irrelevant
		reply.Relevant = false
		reply.VoteYes = true
		return
	}
	// try acquire locks
	locked := make([]string,0, len(keys))
	for k := range keys {
		item := sv.store[k]
		item.lock.Lock()
		locked = append(locked,k)
	}
	// success
	sv.lockedKeys[tid] = locked
	sv.transactions[tid] = stateVotedYes
	reply.Relevant = true
	reply.VoteYes  = true
}



// Abort handler
//
// This function should abort the given transaction
// Make sure to release any held locks
func (sv *Server) Abort(args *RPCArgs, reply *struct{}) {
	// Your code here
	sv.mu.Lock()
	defer sv.mu.Unlock()
	tid := args.Tid
	// release locks
	for _, k := range sv.lockedKeys[tid] {
		sv.store[k].lock.Unlock()
	}
    // delete locks
	delete(sv.lockedKeys, tid)
	delete(sv.writeLog, tid)
	delete(sv.readLog, tid)
	sv.transactions[tid] = stateAborted
}

    
// Query handler
//
// This function should reply with information about all known transactions
func (sv *Server) Query(args struct{}, reply *QueryReply) {
	// Your code here
	sv.mu.Lock()
	defer sv.mu.Unlock()
    // collect transactions
	reply.Transactions = make(map[int]TransactionState)
	for tid, st := range sv.transactions {
		reply.Transactions[tid] = st
        // collect readResults
	}
}

// PreCommit handler
//
// This function should confirm that the server is ready to commit
// Hint: the protocol tells us to always just acknowledge preCommit,
// so there isn't too much to do here
func (sv *Server) PreCommit(args *RPCArgs, reply *struct{}) {
	// Your code here
	sv.mu.Lock()
	defer sv.mu.Unlock()
    // confirm that the server is ready to commit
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
	// apply writes
	if wl, ok := sv.writeLog[tid]; ok {
		for k,v := range wl {
			item, exists := sv.store[k]
			if !exists {
				item = &StoreItem{}
				sv.store[k] = item
			}
			item.value = v
		}
	}
	// collect readResults
	reply.ReadValues = make(map[string]interface{})
	if rl, ok := sv.readLog[tid]; ok {
		for k,v := range rl {
			reply.ReadValues[k] = v
		}
	}
	// unlock
	for _, k := range sv.lockedKeys[tid] {
		sv.store[k].lock.Unlock()
	}
	delete(sv.lockedKeys, tid)
	delete(sv.writeLog, tid)
	delete(sv.readLog, tid)
	sv.transactions[tid] = stateCommitted
}
// Get
//
// This function should log a Get operation
func (sv *Server) Get(tid int, key string) {
	sv.mu.Lock()
	defer sv.mu.Unlock()

	if _, ok := sv.readLog[tid]; !ok {
		sv.readLog[tid] = make(map[string]interface{})
	}
	item := sv.store[key]
	item.lock.RLock() // acquire read lock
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
	// initialize writeLog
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
		// Initialize fields here
		store:        make(map[string]*StoreItem),
        transactions: make(map[int]TransactionState),
        lockedKeys:   make(map[int][]string),
		writeLog:     make(map[int]map[string]interface{}),
		readLog:      make(map[int]map[string]interface{}),
	}
	for _, k := range keys {
		sv.store[k] = &StoreItem{}
	}
	return sv
}
