package main

type AppendEntriesRequest struct {
	Term         int //leaders term
	LeaderID     int
	LeaderCommit int   //leaders commit index
	PrevLogIndex int   //index of log entry immediately preceding new ones
	PrevLogTerm  int   //term of PrevLogIndex entry
	Entries      []Log //log entries to store (empty for heartbeat)
}

type AppendEntriesResponse struct {
	Term    int  //For the leader to update their term
	Success bool //true if follower contained entry matching PrevLogIndex and PrevLogTerm
}

type RequestVoteRequest struct {
	Term         int //candidate's term
	CandidateID  int //candidate requesting vote
	LastLogIndex int //index of candidate's last log entry
	LastLogTerm  int //term of candidate's last log entry
}

type RequestVoteResponse struct {
	Term        int  //currentTerm, for candidate to update itself
	VoteGranted bool //true means candidate received vote
}
