package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"sync"
	"sync/atomic"
	"time"
	"cs351/labrpc"
	"math/rand"
	"fmt"
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

// Used to differentiate server states
type RaftState string

const (
	Follower  RaftState = "Follower"
	Candidate RaftState = "Candidate"
	Leader    RaftState = "Leader"
)

// Logs for Part B 
type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers
	me    int                 // This peer's index into peers[]
	dead  int32               // Set by Kill()

	// Your data here (3A, 3B).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int 		  // Latest term server has seen (initalized to 0 on first boot, increases monotonically)
	votedFor    int			  // candidateId that recieved vote in current term (or null if none)
	log 		[]LogEntry    // log entries for Part B eventually

								  // should be fore 3b
	commitIndex int        	  // index of highest log entry known to be committed
	lastApplied int           // index of highest log entry applied to state machine

	nextIndex  []int       	  // each server has an index of the next log entry to send to that server (initalized to leader last log index + 1)
	matchIndex []int          // for eachentry known to be replicated on server (initialized to 0) 

	state             RaftState     // Follower, Candidate, or Leader
	lastHeartbeat     time.Time     // time of last heartbeat received
	electionTimeout   time.Duration // randomized election timeout
	heartbeatInterval time.Duration //  interval for leaders to send heartbeast to followers

	applyCh chan ApplyMsg
	applyCond *sync.Cond 
}
// ------------------------------
// Utility functions
// ------------------------------
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
    defer rf.mu.Unlock()
	isleader = (rf.state == Leader)
	term = rf.currentTerm
    return term, isleader
}

// Example RequestVote RPC arguments structure.
// Field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int   		  // candidates term
	CandidateId  int 		  // candidate requesting vote
	LastLogIndex int          // index of candidates last log entry
	LastLogTerm  int		  // term of candidates last log entry
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int		     // currentTerm, for candidate to update itself
	VoteGranted bool         // true means candidate recieved vote
}

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	fmt.Printf("[My index is %d] Received RequestVote from %d for term %d (current term: %d)\n", rf.me, args.CandidateId, args.Term, rf.currentTerm)

	if args.Term < rf.currentTerm {     // Reject if the candidate's term is older.
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}
	if args.Term > rf.currentTerm {    // If candidate's term is greater, update our term and become follower.
		fmt.Printf("[Raft %d] Updating term from %d to %d and becoming Follower\n", rf.me, rf.currentTerm, args.Term)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}


	lastLogIndex := len(rf.log) - 1    // Check candidate's log is at least as up-to-date as receiver's log.
	var lastLogTerm int
	if lastLogIndex >= 0 {
		lastLogTerm = rf.log[lastLogIndex].Term
	} else {
		lastLogTerm = 0
	}
	upToDate := (args.LastLogTerm > lastLogTerm) ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	// Grant vote if we haven't voted yet or already voted for the candidate, and the log is up-to-date.
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.lastHeartbeat = time.Now()  // Reset heartbeat timer so we don't start an election.
		fmt.Printf("[Raft %d] Granted vote to %d for term %d\n", rf.me, args.CandidateId, args.Term)

	} else {
		reply.VoteGranted = false
		fmt.Printf("[Raft %d] Denied vote to %d for term %d\n", rf.me, args.CandidateId, args.Term)

	}
	reply.Term = rf.currentTerm
}

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

type AppendEntriesArgs struct {
	Term     int 
	LeaderId int 
	PrevLogIndex int
	PrevLogTerm int
	Entries []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int  
	Success bool 
}
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {    // If term is greater, increment currentTerm and convert to follower.
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	rf.state = Follower
	rf.lastHeartbeat = time.Now()

	reply.Term = rf.currentTerm

	// Check log consistency: does our log contain an entry at args.PrevLogIndex with term args.PrevLogTerm?
	if args.PrevLogIndex >= len(rf.log) || (args.PrevLogIndex >= 0 && rf.log[args.PrevLogIndex].Term != args.PrevLogTerm) {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	// Append any new entries not already in the log.
	newIndex := args.PrevLogIndex + 1
	for i := 0; i < len(args.Entries); i++ {
		if newIndex+i < len(rf.log) {
			if rf.log[newIndex+i].Term != args.Entries[i].Term {
				rf.log = rf.log[:newIndex+i]
				for j := i; j < len(args.Entries); j++ {
					rf.log = append(rf.log, args.Entries[j])
				}
				break
			}
		} else {
			for j := i; j < len(args.Entries); j++ {
				rf.log = append(rf.log, args.Entries[j])
			}
			break
		}
	}


	// If leaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.log)-1)
	}
	// Apply newly committed entries.
	rf.applyEntries()

	reply.Success = true
	fmt.Printf("[Raft %d] AppendEntries successful from leader %d, log now has %d entries, commitIndex = %d\n", rf.me, args.LeaderId, len(rf.log), rf.commitIndex)
	reply.Term = rf.currentTerm
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

// ------------------------------
// applyEntries applies committed entries to the service.
// ------------------------------
func (rf *Raft) applyEntries() {
	// Assumes rf.mu is locked.
	for rf.lastApplied < rf.commitIndex {
		rf.lastApplied++
		applyMsg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.lastApplied].Command,
			CommandIndex: rf.lastApplied,
		}
		// Send the message (this call may block, so co  ider using a buffered channel or a separate goroutine if needed)
		rf.applyCh <- applyMsg
	}
}

// ------------------------------
// heartbeats is used by the leader to send AppendEntries RPCs to all peers.
// ------------------------------
func (rf *Raft) heartbeats() {
	rf.mu.Lock()
	term := rf.currentTerm
	// For each peer, build and send the AppendEntries RPC asynchronously.
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		// Calculate prevLogIndex and prevLogTerm for this follower.
		prevIndex := rf.nextIndex[i] - 1
		prevTerm := 0
		if prevIndex >= 0 && prevIndex < len(rf.log) {
			prevTerm = rf.log[prevIndex].Term
		}
		entries := make([]LogEntry, len(rf.log[rf.nextIndex[i]:]))
		copy(entries, rf.log[rf.nextIndex[i]:])
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderId:     rf.me,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		go func(peer int, args *AppendEntriesArgs) {
			var reply AppendEntriesReply
			if rf.sendAppendEntries(peer, args, &reply) {
				
				rf.mu.Lock()
				defer rf.mu.Unlock()
				// Step down if leader's term is out of date.
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
					rf.persist()
					return
				}
				if reply.Success {
					// Update nextIndex and matchIndex for this follower.
					rf.nextIndex[peer] = args.PrevLogIndex + len(args.Entries) + 1
					rf.matchIndex[peer] = rf.nextIndex[peer] - 1
					// Try to update commitIndex: only entries from current term are committed.
					for N := len(rf.log) - 1; N > rf.commitIndex; N-- {
						if rf.log[N].Term != rf.currentTerm {
							continue
						}
						count := 1
						for j := range rf.peers {
							if j != rf.me && rf.matchIndex[j] >= N {
								count++
							}
						}
						if count > len(rf.peers)/2 {
							rf.commitIndex = N
							rf.applyEntries()
							break
						}
					}
				} else {
					// On failure, back off nextIndex.
					rf.nextIndex[peer] = max(1, rf.nextIndex[peer]-1)
				}
			}
		}(i, args)
	}
	rf.mu.Unlock()
}




// persist() persists Raft's state to stable storage.

func (rf *Raft) persist() {}

// readPersist() restores previously persisted state.
func (rf *Raft) readPersist(data []byte) {}



// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	
	// Your code here (3B).
	// case where it isnt the leader
	isLeader := false

	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return index, term, isLeader
	}

	term = rf.currentTerm
	isLeader = true
	
	fmt.Printf("[Raft %d] Start() appending new command at index %d, term %d\n", rf.me, index, term)
	// Append the new command to the log.
	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	index = len(rf.log) - 1
	term = rf.currentTerm
	// Update nextIndex and matchIndex for the leader.
	// Update leader's own indices.
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1
	rf.persist()
	rf.mu.Unlock()

	// Broadcast to followers.
	rf.heartbeats()

	return index, term, isLeader
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for !rf.killed() {
		time.Sleep(50 * time.Millisecond)
		rf.mu.Lock()
		now := time.Now()
		// If leader: if it's time to send heartbeats.
		if rf.state == Leader && now.Sub(rf.lastHeartbeat) >= rf.heartbeatInterval {
			fmt.Printf("[Ticker] Server %d (Leader) sending heartbeats\n", rf.me)
			rf.mu.Unlock()
			rf.heartbeats()
		} else if rf.state != Leader && now.Sub(rf.lastHeartbeat) >= rf.electionTimeout {
			// Election timeout: start election if not leader.
			fmt.Printf("[Ticker] Server %d election timeout; starting election for term %d\n", rf.me, rf.currentTerm+1)
			rf.state = Candidate
			rf.currentTerm++
			rf.votedFor = rf.me
			votes := 1
			currentTerm := rf.currentTerm
			lastIndex := len(rf.log) - 1
			var lastTerm int
			if lastIndex >= 0 {
				lastTerm = rf.log[lastIndex].Term
			} else {
				lastTerm = 0
			}
			fmt.Printf("[Ticker] Server %d transitioning to Candidate for term %d, lastLogIndex=%d, lastLogTerm=%d\n",
				rf.me, currentTerm, lastIndex, lastTerm)
			rf.lastHeartbeat = time.Now() // Reset timer.
			rf.mu.Unlock()

			var wg sync.WaitGroup
			for i := range rf.peers {
				if i == rf.me {
					continue
				}
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					args := RequestVoteArgs{
						Term:         currentTerm,
						CandidateId:  rf.me,
						LastLogIndex: lastIndex,
						LastLogTerm:  lastTerm,
					}
					var reply RequestVoteReply
					if rf.sendRequestVote(i, &args, &reply) {
						rf.mu.Lock()
						defer rf.mu.Unlock()
						
						// If state changed during RPC, then ignore this vote.
						if rf.state != Candidate || currentTerm != rf.currentTerm {
							fmt.Printf("[Ticker] Server %d ignoring reply from peer %d due to state change (State: %s, Term: %d)\n",
								rf.me, i, rf.state, rf.currentTerm)
							return
						}
						if reply.VoteGranted {
							votes++
							fmt.Printf("[Ticker] Server %d received vote from peer %d (Total votes: %d)\n",
								rf.me, i, votes)
							if votes > len(rf.peers)/2 && rf.state == Candidate {
								fmt.Printf("[Ticker] Server %d wins election for term %d and becomes Leader\n",
									rf.me, currentTerm)
								rf.state = Leader
								rf.lastHeartbeat = time.Now()
							}
						} else if reply.Term > rf.currentTerm {
							fmt.Printf("[Ticker] Server %d received higher term (%d) from peer %d; stepping down to Follower\n",
								rf.me, reply.Term, i)
							rf.currentTerm = reply.Term
							rf.state = Follower
							rf.votedFor = -1
							rf.persist()
						} else {
							// Optionally, you could log a vote rejection.
							fmt.Printf("[Ticker] Server %d did not receive vote from peer %d (reply: %+v)\n",
								rf.me, i, reply)
						}
					} else {
						fmt.Printf("[Ticker] Server %d did not receive vote response from peer %d\n", rf.me, i)
					}
				}(i)
			}
			wg.Wait()
		} else {
			rf.mu.Unlock()
		}
	}
}


// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:             peers,
		me:                me,
		applyCh:           applyCh,
		log:               []LogEntry{{}}, // log[0] is a dummy entry to simplify indices
		votedFor:          -1,
		state:             Follower,
		lastHeartbeat:     time.Now(),
		electionTimeout:   time.Duration(300+rand.Intn(200)) * time.Millisecond,
		heartbeatInterval: 100 * time.Millisecond,
	}
	// Initialize nextIndex and matchIndex.
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	for i := range peers {
		rf.nextIndex[i] = len(rf.log) // start at log length (dummy entry present)
		rf.matchIndex[i] = 0
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	go rf.ticker()
	return rf
}