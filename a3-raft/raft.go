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
	if args.Term < rf.currentTerm {     // Reject if the candidate's term is older.
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}
	if args.Term > rf.currentTerm {    // If candidate's term is greater, update our term and become follower.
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
	} else {
		reply.VoteGranted = false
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
	reply.Success = true
}

func (rf *Raft) heartbeats() {
	rf.mu.Lock()
	term := rf.currentTerm
	rf.mu.Unlock()

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(i int) {
			args := AppendEntriesArgs{
				Term:     term,
				LeaderId: rf.me,
			}
			var reply AppendEntriesReply
			if rf.peers[i].Call("Raft.AppendEntries", &args, &reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
				}
			}
		}(i)
	}

	rf.mu.Lock()
	rf.lastHeartbeat = time.Now()
	rf.mu.Unlock()
}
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
	isLeader := false

	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return index, term, isLeader
	}

	term = rf.currentTerm
	isLeader = true

	// Append the new command to the leader’s log
	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})
	index = len(rf.log) - 1

	// Lazy init of nextIndex and matchIndex
	if rf.nextIndex == nil {
		rf.nextIndex = make([]int, len(rf.peers))
		rf.matchIndex = make([]int, len(rf.peers))
		for i := range rf.peers {
			rf.nextIndex[i] = len(rf.log)
			rf.matchIndex[i] = 0
		}
	}
	rf.mu.Unlock()

	// Send AppendEntries to all followers
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(i int) {
			rf.mu.Lock()
			prevLogIndex := rf.nextIndex[i] - 1
			prevLogTerm := 0
			if prevLogIndex >= 0 && prevLogIndex < len(rf.log) {
				prevLogTerm = rf.log[prevLogIndex].Term
			}
			entries := append([]LogEntry{}, rf.log[rf.nextIndex[i]:])
			args := AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			var reply AppendEntriesReply
			if rf.peers[i].Call("Raft.AppendEntries", &args, &reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()

				if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
					return
				}

				if reply.Success {
					rf.matchIndex[i] = args.PrevLogIndex + len(args.Entries)
					rf.nextIndex[i] = rf.matchIndex[i] + 1

					// Try to commit new entries
					for N := len(rf.log) - 1; N > rf.commitIndex; N-- {
						count := 1 // leader itself
						for j := range rf.peers {
							if j != rf.me && rf.matchIndex[j] >= N && rf.log[N].Term == rf.currentTerm {
								count++
							}
						}
						if count > len(rf.peers)/2 {
							rf.commitIndex = N
							break
						}
					}
				} else {
					rf.nextIndex[i] = max(1, rf.nextIndex[i]-1)
				}
			}
		}(i)
	}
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
	for rf.killed() == false {
		time.Sleep(50 * time.Millisecond)
		rf.mu.Lock()
		now := time.Now()
		// If not leader and no heartbeat has been received in electionTimeout, start election.
		if rf.state == Leader && now.Sub(rf.lastHeartbeat) >= rf.heartbeatInterval {
			rf.mu.Unlock()
			rf.heartbeats()
		} else if rf.state != Leader && now.Sub(rf.lastHeartbeat) >= rf.electionTimeout {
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
			rf.lastHeartbeat = time.Now()   // Reset timer.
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
						
						if rf.state != Candidate || currentTerm != rf.currentTerm {  // If state changed during RPC, ignore the reply.
							return
						}
						if reply.VoteGranted {
							votes++
							if votes > len(rf.peers)/2 && rf.state == Candidate {
								rf.state = Leader
								rf.lastHeartbeat = time.Now()
							}
						} else if reply.Term > rf.currentTerm {
							rf.currentTerm = reply.Term
							rf.state = Follower
							rf.votedFor = -1
						}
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
	rf := &Raft{}
	rf.peers = peers
	rf.me = me
	rf.applyCh = applyCh

	// Your initialization code here (3A, 3B).
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.log = make([]LogEntry, 0)
	// rf.commitIndex = 0
	// rf.lastApplied = 0
	rf.state = Follower
	rf.lastHeartbeat = time.Now()

	// Set electionTimeout to a random duration between 300-500ms.
	rf.electionTimeout = time.Duration(300+rand.Intn(200)) * time.Millisecond

	// Heartbeat interval: 100ms (ensuring no more than 10 per second).
	rf.heartbeatInterval = 100 * time.Millisecond
	
	// start ticker goroutine to start elections.
	go rf.ticker()

	return rf
}
