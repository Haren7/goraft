package main

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

type State string

const (
	Follower  State = "follower"
	Candidate State = "candidate"
	Leader    State = "leader"
)

type Log struct {
	Term  int
	Index int
	Data  string
}

type Node struct {
	State           State
	ID              int
	LeaderID        int         //ID of the leader, update by the append entries rpc. Needed to forward client requests
	Term            int         //Current term known to this Node
	CommitIndex     int         //Node receives this from leader in append entries and update its own state. This refers to the index the leader has committed to the State Machine
	LastApplied     int         //The index of the log that the node has committed
	VotedFor        int         //ID of the node that this node voted for in the current term. Ensures that the candidate votes for only node per term
	Logs            []Log       //Entries accepted by the node
	StateMachine    []string    //Can be *sql.DB in practice
	NextIndex       map[int]int //For each server, index of next log entry to send
	MatchIndex      map[int]int //For each server, index of highest log entry known to be replicated
	Nodes           []*Node     //Pointers to other nodes for RPC calls
	ElectionTimeout time.Duration
	lastHeartbeat   time.Time   //Last time we received a heartbeat
}

func NewNode(id int) *Node {
	return &Node{
		ID:              id,
		State:           Follower,
		Term:            0,
		VotedFor:        -1, // -1 means no vote
		CommitIndex:     0,
		LastApplied:     0,
		Logs:            []Log{{Term: 0, Index: 0, Data: ""}}, // Initialize with empty log at index 0
		StateMachine:    []string{},
		NextIndex:       make(map[int]int),
		ElectionTimeout: time.Millisecond * time.Duration(150+rand.Intn(150)), // 150-300ms timeout
		lastHeartbeat:   time.Now(),
	}
}

func (r *Node) SetNodes(ctx context.Context, nodes []*Node) {
	r.Nodes = nodes
	r.NextIndex = make(map[int]int)
	r.MatchIndex = make(map[int]int)
	// Initialize NextIndex for each node to leader's last log index + 1
	for _, node := range nodes {
		r.NextIndex[node.ID] = len(r.Logs)
		r.MatchIndex[node.ID] = 0
	}
}

func (r *Node) ReceiveRequest(ctx context.Context, data string) (int, error) {
	//Raft guarantees that there will be only one leader at a given time
	if r.State == Leader {
		err := r.acceptRequest(ctx, data)
		if err != nil {
			//a majority was not found
			return 0, fmt.Errorf("cluster unavailable")
		}
		// return 0 indicates the this node was the leader
		return 0, nil
	} else {
		//forward to the actual leader via RPC
		//for the purpose of this project, return the leader id
		return r.LeaderID, nil
	}
}

func (r *Node) processAppendEntries(ctx context.Context, data AppendEntriesRequest) (AppendEntriesResponse, error) {
	// 1. Reply false if term < currentTerm
	if data.Term < r.Term {
		return AppendEntriesResponse{
			Term:    r.Term,
			Success: false,
		}, nil
	}

	// 2. If RPC request contains term > currentTerm, set currentTerm = term, convert to follower
	if data.Term > r.Term {
		r.Term = data.Term
		r.State = Follower
		r.VotedFor = -1
		r.LeaderID = data.LeaderID
	}

	// Update leader ID if we see a valid leader
	if data.Term >= r.Term {
		r.LeaderID = data.LeaderID
		r.lastHeartbeat = time.Now()
	}

	// 3. Reply false if log doesn't contain an entry at PrevLogIndex whose term matches PrevLogTerm
	prevLogIndex := data.PrevLogIndex
	prevLogTerm := data.PrevLogTerm

	// Check if we have an entry at PrevLogIndex
	if prevLogIndex >= len(r.Logs) {
		return AppendEntriesResponse{
			Term:    r.Term,
			Success: false,
		}, nil
	}

	// Check if the term matches
	if prevLogIndex >= 0 && prevLogIndex < len(r.Logs) {
		if r.Logs[prevLogIndex].Term != prevLogTerm {
			return AppendEntriesResponse{
				Term:    r.Term,
				Success: false,
			}, nil
		}
	}

	// 4. If an existing entry conflicts with a new one (same index but different terms),
	// delete the existing entry and all that follow it
	if len(data.Entries) > 0 {
		// Find where to start appending
		appendStartIndex := prevLogIndex + 1

		// Check for conflicts and truncate if necessary
		if appendStartIndex < len(r.Logs) {
			// Check if there's a conflict
			conflict := false
			for i, newEntry := range data.Entries {
				existingIndex := appendStartIndex + i
				if existingIndex < len(r.Logs) {
					if r.Logs[existingIndex].Term != newEntry.Term {
						conflict = true
						break
					}
				}
			}

			// Truncate log from appendStartIndex onwards
			if conflict || len(data.Entries) > 0 {
				r.Logs = r.Logs[:appendStartIndex]
			}
		}

		// 5. Append any new entries not already in the log
		for _, entry := range data.Entries {
			entry.Index = len(r.Logs)
			r.Logs = append(r.Logs, entry)
		}
	}

	// 6. If LeaderCommit > commitIndex, set commitIndex = min(leaderCommit, index of last new entry)
	if data.LeaderCommit > r.CommitIndex {
		lastNewEntryIndex := len(r.Logs) - 1
		if data.LeaderCommit < lastNewEntryIndex {
			r.CommitIndex = data.LeaderCommit
		} else {
			r.CommitIndex = lastNewEntryIndex
		}
	}

	// 7. Apply committed entries to state machine
	r.applyCommittedEntries()

	return AppendEntriesResponse{
		Term:    r.Term,
		Success: true,
	}, nil
}

func (r *Node) processRequestVote(ctx context.Context, data RequestVoteRequest) (RequestVoteResponse, error) {
	// 1. Reply false if term < currentTerm
	if data.Term < r.Term {
		return RequestVoteResponse{
			Term:        r.Term,
			VoteGranted: false,
		}, nil
	}

	// 2. If RPC request contains term > currentTerm, set currentTerm = term, convert to follower
	if data.Term > r.Term {
		r.Term = data.Term
		r.State = Follower
		r.VotedFor = -1
	}

	// 3. If VotedFor is null or candidateId, and candidate's log is at least as up-to-date as receiver's log, grant vote
	lastLogIndex := len(r.Logs) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = r.Logs[lastLogIndex].Term
	}

	// Check if we already voted for someone else in this term
	if r.VotedFor != -1 && r.VotedFor != data.CandidateID && r.Term == data.Term {
		return RequestVoteResponse{
			Term:        r.Term,
			VoteGranted: false,
		}, nil
	}

	// Check if candidate's log is at least as up-to-date
	// Compare last log term, then last log index
	logUpToDate := false
	if data.LastLogTerm > lastLogTerm {
		logUpToDate = true
	} else if data.LastLogTerm == lastLogTerm {
		if data.LastLogIndex >= lastLogIndex {
			logUpToDate = true
		}
	}

	if logUpToDate {
		r.VotedFor = data.CandidateID
		r.State = Follower
		return RequestVoteResponse{
			Term:        r.Term,
			VoteGranted: true,
		}, nil
	}

	return RequestVoteResponse{
		Term:        r.Term,
		VoteGranted: false,
	}, nil
}

func (r *Node) acceptRequest(ctx context.Context, data string) error {
	if r.State != Leader {
		return fmt.Errorf("not the leader")
	}

	// Add to leader's log
	newIndex := len(r.Logs)
	newEntry := Log{
		Term:  r.Term,
		Index: newIndex,
		Data:  data,
	}
	r.Logs = append(r.Logs, newEntry)

	// Send AppendEntries to all followers
	totalNodes := len(r.Nodes) + 1 // Include self
	majority := (totalNodes / 2) + 1
	successCount := 1 // Count self

	// Send to all followers
	for _, node := range r.Nodes {
		// Get the next index for this node
		nextIdx := r.NextIndex[node.ID]
		if nextIdx > newIndex {
			nextIdx = newIndex
		}

		// Prepare entries to send (from nextIdx to end)
		entriesToSend := []Log{}
		if nextIdx <= newIndex {
			for i := nextIdx; i <= newIndex; i++ {
				if i < len(r.Logs) {
					entriesToSend = append(entriesToSend, r.Logs[i])
				}
			}
		}

		// Calculate prevLogIndex and prevLogTerm for this specific node
		nodePrevLogIndex := nextIdx - 1
		nodePrevLogTerm := 0
		if nodePrevLogIndex >= 0 && nodePrevLogIndex < len(r.Logs) {
			nodePrevLogTerm = r.Logs[nodePrevLogIndex].Term
		}

		resp, err := node.ReceiveAppendEntries(ctx, AppendEntriesRequest{
			Term:         r.Term,
			LeaderID:     r.ID,
			LeaderCommit: r.CommitIndex,
			PrevLogIndex: nodePrevLogIndex,
			PrevLogTerm:  nodePrevLogTerm,
			Entries:      entriesToSend,
		})

		if err != nil {
			fmt.Printf("Error appending entries to node %d: %v\n", node.ID, err)
			// Decrement nextIndex for retry
			if r.NextIndex[node.ID] > 0 {
				r.NextIndex[node.ID]--
			}
			continue
		}

		// If we see a higher term, step down
		if resp.Term > r.Term {
			r.Term = resp.Term
			r.State = Follower
			r.VotedFor = -1
			return fmt.Errorf("stepped down due to higher term")
		}

		if resp.Success {
			// Update nextIndex and matchIndex for successful replication
			r.NextIndex[node.ID] = newIndex + 1
			r.MatchIndex[node.ID] = newIndex
			successCount++
		} else {
			// Decrement nextIndex for retry
			if r.NextIndex[node.ID] > 0 {
				r.NextIndex[node.ID]--
			}
		}
	}

	// Check if majority replicated
	if successCount >= majority {
		// Update commit index if this entry is in current term
		if newEntry.Term == r.Term {
			// Check if majority has replicated this entry
			matchCount := 1 // Count self
			for _, node := range r.Nodes {
				if r.MatchIndex[node.ID] >= newIndex {
					matchCount++
				}
			}
			if matchCount >= majority {
				r.CommitIndex = newIndex
				r.applyCommittedEntries()
			}
		}
		return nil
	}

	return fmt.Errorf("failed to replicate to majority")
}

func (r *Node) sendHeartbeat(ctx context.Context) {
	if r.State != Leader {
		return
	}

	// Send AppendEntries (heartbeat) to all followers
	for _, node := range r.Nodes {
		nextIdx := r.NextIndex[node.ID]
		if nextIdx > len(r.Logs) {
			nextIdx = len(r.Logs)
		}

		// Prepare entries to send
		entriesToSend := []Log{}
		if nextIdx < len(r.Logs) {
			for i := nextIdx; i < len(r.Logs); i++ {
				entriesToSend = append(entriesToSend, r.Logs[i])
			}
		}

		// Calculate prevLogIndex and prevLogTerm
		prevLogIndex := nextIdx - 1
		prevLogTerm := 0
		if prevLogIndex >= 0 && prevLogIndex < len(r.Logs) {
			prevLogTerm = r.Logs[prevLogIndex].Term
		}

		heartBeat := AppendEntriesRequest{
			Term:         r.Term,
			LeaderID:     r.ID,
			LeaderCommit: r.CommitIndex,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entriesToSend,
		}

		response, err := node.ReceiveAppendEntries(ctx, heartBeat)
		if err == nil {
			// If we see a higher term, step down
			if response.Term > r.Term {
				r.Term = response.Term
				r.State = Follower
				r.VotedFor = -1
				return
			}

			if response.Success {
				// Update indices
				if len(entriesToSend) > 0 {
					lastIndex := entriesToSend[len(entriesToSend)-1].Index
					r.NextIndex[node.ID] = lastIndex + 1
					r.MatchIndex[node.ID] = lastIndex
				}
			} else {
				// Decrement nextIndex for retry
				if r.NextIndex[node.ID] > 0 {
					r.NextIndex[node.ID]--
				}
			}
		}
	}
}

func (r *Node) getPrevLogTermAndIndex() (int, int) {
	if len(r.Logs) == 0 {
		return 0, 0
	}
	log := r.Logs[len(r.Logs)-1]
	return log.Index, log.Term
}

func (r *Node) applyCommittedEntries() {
	// Apply all entries between LastApplied and CommitIndex to state machine
	for r.LastApplied < r.CommitIndex {
		r.LastApplied++
		if r.LastApplied < len(r.Logs) {
			entry := r.Logs[r.LastApplied]
			if entry.Data != "" { // Don't apply empty log entries
				r.StateMachine = append(r.StateMachine, entry.Data)
			}
		}
	}
}

// ReceiveAppendEntries is the public RPC method for receiving AppendEntries
func (r *Node) ReceiveAppendEntries(ctx context.Context, req AppendEntriesRequest) (AppendEntriesResponse, error) {
	return r.processAppendEntries(ctx, req)
}

// ReceiveRequestVote is the public RPC method for receiving RequestVote
func (r *Node) ReceiveRequestVote(ctx context.Context, req RequestVoteRequest) (RequestVoteResponse, error) {
	return r.processRequestVote(ctx, req)
}

// StartElection starts an election when the node becomes a candidate
func (r *Node) StartElection(ctx context.Context) {
	r.State = Candidate
	r.Term++
	r.VotedFor = r.ID // Vote for self

	lastLogIndex := len(r.Logs) - 1
	lastLogTerm := 0
	if lastLogIndex >= 0 {
		lastLogTerm = r.Logs[lastLogIndex].Term
	}

	voteReq := RequestVoteRequest{
		Term:         r.Term,
		CandidateID:  r.ID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	votesReceived := 1             // Count self vote
	totalNodes := len(r.Nodes) + 1 // Include self
	majority := (totalNodes / 2) + 1

	// Send RequestVote RPCs to all other nodes (synchronously)
	for _, node := range r.Nodes {
		resp, err := node.ReceiveRequestVote(ctx, voteReq)
		if err == nil && resp.VoteGranted && resp.Term == r.Term {
			votesReceived++
			if votesReceived >= majority {
				// Won election, become leader
				r.State = Leader
				r.LeaderID = r.ID
				// Initialize NextIndex and MatchIndex for all followers
				for _, n := range r.Nodes {
					r.NextIndex[n.ID] = len(r.Logs)
					r.MatchIndex[n.ID] = 0
				}
				return
			}
		} else if err == nil {
			// If we see a higher term, update our term and become follower
			if resp.Term > r.Term {
				r.Term = resp.Term
				r.State = Follower
				r.VotedFor = -1
				return
			}
		}
	}
}

// Run is the main loop for the node
func (r *Node) Run(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond) // Check every 50ms
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// If we're the leader, send heartbeats
			if r.State == Leader {
				r.sendHeartbeat(ctx)
				r.updateCommitIndex()
			} else {
				// Check if election timeout has passed
				if time.Since(r.lastHeartbeat) > r.ElectionTimeout {
					// Election timeout - start election if we're a follower or candidate
					if r.State == Follower || r.State == Candidate {
						r.StartElection(ctx)
						// Reset election timeout with new random value
						r.ElectionTimeout = time.Millisecond * time.Duration(150+rand.Intn(150))
						r.lastHeartbeat = time.Now()
					}
				}
			}
		}
	}
}

// updateCommitIndex updates the commit index based on match indices
func (r *Node) updateCommitIndex() {
	if r.State != Leader {
		return
	}

	// Find the highest index that is replicated on a majority
	for n := len(r.Logs) - 1; n > r.CommitIndex; n-- {
		count := 1 // Count self
		for _, node := range r.Nodes {
			if r.MatchIndex[node.ID] >= n {
				count++
			}
		}
		totalNodes := len(r.Nodes) + 1
		majority := (totalNodes / 2) + 1
		if count >= majority && r.Logs[n].Term == r.Term {
			r.CommitIndex = n
			r.applyCommittedEntries()
			break
		}
	}
}
