# Bonus: Raft

## Introduction
This is a bonus assignment for the Raft paper. The goal of this assignment is to implement the following sections of the Raft consensus algorithm. Each fully completed section will add 2.5% on top of your final grade (5% total). Aditionally, please be mindful that staff will prioritice helping those working on the main assignment over those working on the bonus.

Good luck!

## Part 4C: Log Persistence

If a Raft-based server reboots it should resume service where it left off. This requires that Raft keep persistent state that survives a reboot. The paper's Figure 2 mentions which state should be persistent.

A real implementation would write Raft's persistent state to disk each time it changed, and would read the state from disk when restarting after a reboot. Your implementation won't use the disk; instead, it will save and restore persistent state from a `Persister` object (see `persister.go`). Whoever calls `Raft.Make()` supplies a `Persister` that initially holds Raft's most recently persisted state (if any). Raft should initialize its state from that `Persister`, and should use it to save its persistent state each time the state changes. Use the `Persister`'s `ReadRaftState()` and `SaveRaftState()` methods.

### Task

Complete the functions `persist()` and `readPersist()` in `raft.go` by adding code to save and restore persistent state. You will need to encode (or "serialize") the state as an array of bytes in order to pass it to the `Persister`. Use the `labgob` encoder; see the comments in `persist()` and `readPersist()`. `labgob` is like Go's `gob` encoder but prints error messages if you try to encode structures with lower-case field names.

Insert calls to `persist()` at the points where your implementation changes persistent state. Once you've done this, you should pass the remaining tests.

**Note:** In order to avoid running out of memory, Raft must periodically discard old log entries, but you **do not have** to worry about this until the next part.

### Hints

* Many of the 4C tests involve servers failing and the network losing RPC requests or replies. These events are non-deterministic, and you may get lucky and pass the tests, even though your code has bugs. Typically running the test several times will expose those bugs.
* You will probably need the optimization that backs up nextIndex by more than one entry at a time. Look at the [extended Raft](https://cs-people.bu.edu/liagos/651-2022/papers/raft-extended.pdf) paper starting at the bottom of page 7 and top of page 8 (marked by a gray line). The paper is vague about the details; you will need to fill in the gaps, perhaps with the help of the Raft lectures.

#### A few other hints:
* Run git pull to get the latest lab software.
* The 4C tests are more demanding than those for 4A or 4B, and failures may be caused by problems in your code for 4A or 4B.

Your code should pass all the 4C tests (as shown below), as well as the 4A and 4B tests.

```
$ go test -run 4C -race
Test (4C): basic persistence ...
  ... Passed --   7.2  3  206   42208    6
Test (4C): more persistence ...
  ... Passed --  23.2  5 1194  198270   16
Test (4C): partitioned leader and one follower crash, leader restarts ...
  ... Passed --   3.2  3   46   10638    4
Test (4C): Figure 8 ...
  ... Passed --  35.1  5 9395 1939183   25
Test (4C): unreliable agreement ...
  ... Passed --   4.2  5  244   85259  246
Test (4C): Figure 8 (unreliable) ...
  ... Passed --  36.3  5 1948 4175577  216
Test (4C): churn ...
  ... Passed --  16.6  5 4402 2220926 1766
Test (4C): unreliable churn ...
  ... Passed --  16.5  5  781  539084  221
PASS
ok      raft    142.357s
```

It is a good idea to run the tests multiple times before submitting and check that each run prints `PASS`.

```
$ for i in {0..10}; do go test; done
```

## Part 4D: Log Compaction

As things stand now with your code, a rebooting service replays the complete Raft log in order to restore its state. However, it's not practical for a long-running service to remember the complete Raft log forever. Instead, you'll modify Raft to cooperate to save space: from time to time a service will persistently store a "snapshot" of its current state, and Raft will discard log entries that precede the snapshot. When a service falls far behind the leader and must catch up, the service first installs a snapshot and then replays log entries from after the point at which the snapshot was created. Section 7 of the [extended Raft paper](https://cs-people.bu.edu/liagos/651-2022/papers/raft-extended.pdf) outlines the scheme; you will have to design the details.

You may find it helpful to refer to the [diagram](https://pdos.csail.mit.edu/6.824/notes/raft_diagram.pdf) of Raft interactions to understand how the replicated service and Raft communicate.

Your Raft must provide the following function that the service can call with a serialized snapshot of its state:

`Snapshot(index int, snapshot []byte)`

In Lab 4D, the tester calls `Snapshot()` periodically. In Lab 3, you will write a key/value server that calls `Snapshot()`; the snapshot will contain the complete table of key/value pairs. The service layer calls `Snapshot()` on every peer (not just on the leader).

The `index` argument indicates the highest log entry that's reflected in the snapshot. Raft should discard its log entries before that point. You'll need to revise your Raft code to operate while storing only the tail of the log.

You'll need to implement the `InstallSnapshot` RPC discussed in the paper that allows a Raft leader to tell a lagging Raft peer to replace its state with a snapshot. You will likely need to think through how InstallSnapshot should interact with the state and rules in Figure 2.

When a follower's Raft code receives an `InstallSnapshot` RPC, it can use the `applyCh` to send the snapshot to the service in an ApplyMsg. The `ApplyMsg` struct definition already contains the fields you will need (and which the tester expects). Take care that these snapshots only advance the service's state, and don't cause it to move backwards.

If a server crashes, it must restart from persisted data. Your Raft should persist both Raft state and the corresponding snapshot. Use the second argument to `persister.SaveStateAndSnapshot()` to save the state and the snapshot. If there's no snapshot, pass nil as the second argument.

When a server restarts, the application layer reads the persisted snapshot and restores its saved state.

### Task

Modify your Raft code to support snapshots: implement `Snapshot`, and the `InstallSnapshot` RPC, as well as the changes to Raft to support these (e.g, continue to operate with a trimmed log). Your solution is complete when it passes the 4D tests and all the Raft tests.

### Hints

* Send the entire snapshot in a single `InstallSnapshot` RPC. Don't implement Figure 13's `offset` mechanism for splitting up the snapshot.
* Raft must discard old log entries in a way that allows the Go garbage collector to free and re-use the memory; this requires that there be no reachable references (pointers) to the discarded log entries.
* Raft logs can no longer use the position of a log entry or the length of the log to determine log entry indices; you will need to use an indexing scheme independent of log position.
* Even when the log is trimmed, your implemention still needs to properly send the term and index of the entry prior to new entries in `AppendEntries` RPCs; this may require saving and referencing the latest snapshot's `lastIncludedTerm/lastIncludedIndex` (consider whether this should be persisted).
* Raft must store each snapshot in the persister object using `SaveStateAndSnapshot()`.
* A reasonable amount of time to consume for the full set of the tests (4A+4B+4C+4D) is 8 minutes of real time and one and a half minutes of CPU time.


Your code should pass all the 4D tests (as shown below), as well as the 4A, 4B, and 4C tests.

```
$ go test -run 4D
Test (4D): snapshots basic ...
  ... Passed --  11.6  3  176   61716  192
Test (4D): install snapshots (disconnect) ...
  ... Passed --  64.2  3  878  320610  336
Test (4D): install snapshots (disconnect+unreliable) ...
  ... Passed --  81.1  3 1059  375850  341
Test (4D): install snapshots (crash) ...
  ... Passed --  53.5  3  601  256638  339
Test (4D): install snapshots (unreliable+crash) ...
  ... Passed --  63.5  3  687  288294  336
PASS
ok      6.5840/raft      293.456s
```
