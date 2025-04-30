package commit

import "sync"

type StoreItem struct {
	value interface{}
	lock  sync.RWMutex
}

type Server struct {
	mu               sync.Mutex
	store            map[string]*StoreItem
	transactions     map[int]TransactionState
	lockedReadKeys   map[int][]string
	lockedWriteKeys  map[int][]string
	writeLog         map[int]map[string]interface{}
	readLog          map[int]map[string]interface{}
}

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

func (sv *Server) Get(tid int, key string) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	if _, ok := sv.readLog[tid]; !ok {
		sv.readLog[tid] = make(map[string]interface{})
	}
	item := sv.store[key]
	item.lock.RLock()
	val := item.value
	item.lock.RUnlock()
	sv.readLog[tid][key] = val
}

func (sv *Server) Set(tid int, key string, value interface{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	if _, ok := sv.writeLog[tid]; !ok {
		sv.writeLog[tid] = make(map[string]interface{})
	}
	sv.writeLog[tid][key] = value
}

func (sv *Server) Prepare(args *RPCArgs, reply *PrepareReply) {
	sv.mu.Lock()
	defer sv.mu.Unlock()

	tid := args.Tid
	// idempotent: if seen, replay vote
	if state, seen := sv.transactions[tid]; seen {
		reply.Relevant = (state != stateOperations)
		reply.VoteYes = (state == stateVotedYes || state == statePreCommitted)
		return
	}

	// build readKeys / writeKeys
	readKeys := make([]string, 0)
	if rl, ok := sv.readLog[tid]; ok {
		for k := range rl {
			readKeys = append(readKeys, k)
		}
	}
	writeKeys := make([]string, 0)
	if wl, ok := sv.writeLog[tid]; ok {
		for k := range wl {
			writeKeys = append(writeKeys, k)
		}
	}

	if len(readKeys)+len(writeKeys) == 0 {
		reply.Relevant = false
		reply.VoteYes = true
		return
	}

	// TryRLock each readKey
	lockedR := make([]string, 0, len(readKeys))
	for _, k := range readKeys {
		ok := sv.store[k].lock.TryRLock()
		if !ok {
			// rollback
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

	// TryLock each writeKey
	lockedW := make([]string, 0, len(writeKeys))
	for _, k := range writeKeys {
		ok := sv.store[k].lock.TryLock()
		if !ok {
			// rollback both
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

	sv.transactions[tid] = stateVotedYes
	reply.Relevant = true
	reply.VoteYes = true
}

func (sv *Server) Abort(args *RPCArgs, _ *struct{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	tid := args.Tid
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
	sv.transactions[tid] = stateAborted
}

func (sv *Server) Query(_ struct{}, reply *QueryReply) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	reply.Transactions = make(map[int]TransactionState)
	for tid, st := range sv.transactions {
		reply.Transactions[tid] = st
	}
}

func (sv *Server) PreCommit(args *RPCArgs, _ *struct{}) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	sv.transactions[args.Tid] = statePreCommitted
}

func (sv *Server) Commit(args *RPCArgs, reply *CommitReply) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	tid := args.Tid

	// apply writes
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

	// return reads
	reply.ReadValues = make(map[string]interface{})
	if rl, ok := sv.readLog[tid]; ok {
		for k, v := range rl {
			reply.ReadValues[k] = v
		}
	}

	// release locks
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
