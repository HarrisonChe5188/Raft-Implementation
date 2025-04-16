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
}

// Prepare handler
//
// This function should:
// 1. Attempt to obtain locks for the given transaction
// 2. If this succeeds, vote Yes
// 3. If this fails, release any obtained locks and vote No
func (sv *Server) Prepare(args *RPCArgs, reply *PrepareReply) {
	// Your code here
}

// Abort handler
//
// This function should abort the given transaction
// Make sure to release any held locks
func (sv *Server) Abort(args *RPCArgs, reply *struct{}) {
	// Your code here
}

// Query handler
//
// This function should reply with information about all known transactions
func (sv *Server) Query(args struct{}, reply *QueryReply) {
	// Your code here
}

// PreCommit handler
//
// This function should confirm that the server is ready to commit
// Hint: the protocol tells us to always just acknowledge preCommit,
// so there isn't too much to do here
func (sv *Server) PreCommit(args *RPCArgs, reply *struct{}) {
	// Your code here
}

// Commit handler
//
// This function should actually apply the logged operations
// Make sure to release any held locks
func (sv *Server) Commit(args *RPCArgs, reply *CommitReply) {
	// Your code here
}

// Get
//
// This function should log a Get operation
func (sv *Server) Get(tid int, key string) {
	// Your code here
}

// Set
//
// This function should log a Set operation
func (sv *Server) Set(tid int, key string, value interface{}) {
	// Your code here
}

// Initialize new Server
//
// keys is a slice of the keys that this server is responsible for storing
func MakeServer(keys []string) *Server {
	sv := &Server{
		// Initialize fields here
	}
	return sv
}
