package main

import (
	"errors"
	"fmt"
	"math/rand"
	"net/rpc"
	"sync"
	"time"

	"go.uber.org/zap"
)

type NodeType string

const (
	LEADER    NodeType = "leader"
	FOLLOWER  NodeType = "follower"
	CANDIDATE NodeType = "candidate"
)

type LogEntry struct {
	Data string
	Term int64
}

type Member struct {
	Address string
	conn    *rpc.Client
}

type Raft struct {
	mu     sync.Mutex
	logger *zap.Logger
	saddr  string

	ID              string
	MemberIDs       map[string]Member
	CurrentTerm     int64
	VotedFor        *string
	ElectionTimeout time.Duration
	LastMessage     time.Time
	Type            NodeType
	Log             []LogEntry
}

func NewRaft(id string, port int, l *zap.Logger) *Raft {
	var r Raft
	r.saddr = fmt.Sprintf("localhost:%d", port)
	r.ID = id
	r.LastMessage = time.Now()
	r.MemberIDs = make(map[string]Member)
	r.Type = FOLLOWER
	r.CurrentTerm = 0
	r.logger = l

	return &r
}

func (r *Raft) runElectionTimer() {
	r.logger.Info("run election timer called")
	timeoutDuration := time.Duration(150+rand.Intn(150)) * time.Millisecond
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	r.mu.Lock()
	termStarted := r.CurrentTerm
	r.mu.Unlock()

	for range ticker.C {
		r.mu.Lock()

		if r.Type != CANDIDATE && r.Type != FOLLOWER {
			r.logger.Info("inside of election timer", zap.String("state", string(r.Type)))
			r.mu.Unlock()
			return
		}

		if termStarted < r.CurrentTerm {
			r.logger.Info("term changed inside of election timer", zap.String("ID", r.ID))
			r.mu.Unlock()
			return
		}

		if elapsed := time.Since(r.LastMessage); elapsed > timeoutDuration {
			r.logger.Info("election timer ended, starting a new election", zap.String("ID", r.ID))
			r.startElection()
			r.mu.Unlock()
			return
		}

		r.mu.Unlock()
	}
}

func (r *Raft) startElection() {
	r.logger.Info("starting a new election", zap.String("ID", r.ID))

	r.CurrentTerm += 1
	r.Type = CANDIDATE
	r.VotedFor = &r.ID
	savedCurrentTerm := r.CurrentTerm

	voteCount := 1

	if voteCount > len(r.MemberIDs)/2 {
		r.logger.Info("gained the majority vote during election, becoming leader")
		r.becomeLeader()
		return
	}

	for id, member := range r.MemberIDs {
		if id == r.ID {
			continue
		}

		go func(id string, member Member) {
			r.mu.Lock()
			c := member.conn
			lli := 0
			llt := 0
			if len(r.Log) > 0 {
				lli = len(r.Log) - 1
				llt = int(r.Log[lli].Term)
			}
			r.mu.Unlock()

			if c == nil {
				r.logger.Info("dialing to the node inside start election", zap.String("address", member.Address))
				cli, err := rpc.DialHTTP("tcp", member.Address)
				if err != nil {
					r.logger.Error("node not rechable, removiong node", zap.Error(err), zap.String("address", member.Address))
					r.removeNode(id)
					return
				}

				r.mu.Lock()
				member.conn = cli
				r.MemberIDs[id] = member
				r.mu.Unlock()
				c = cli
			}

			args := RequestVoteArgs{
				Term:         r.CurrentTerm,
				CandidateID:  r.ID,
				LastLogIndex: int64(lli),
				LastLogTerm:  int64(llt),
			}

			var res RequestVoteRes

			r.logger.Info("launching request vote rpcs", zap.String("memberID", member.Address), zap.Any("args", args))
			if err := c.Call("Raft.RequestVoteRPC", args, &res); err != nil {
				r.logger.Error("request vote rpc call failed, removing node", zap.String("address", member.Address))
				r.removeNode(id)
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			if r.Type != CANDIDATE {
				r.logger.Info("type not candidate during election", zap.String("type", string(r.Type)))
				return
			}
			if res.Term > savedCurrentTerm {
				r.logger.Info("found a requestor with a greater term, becoming follower")
				r.becomeFollower(res.Term)
				return
			} else if res.Term == savedCurrentTerm {
				if res.VoteGranted {
					voteCount++
					if voteCount >= (len(r.MemberIDs)+1)/2 {
						r.logger.Info("gained the majority vote during election, becoming leader")
						r.becomeLeader()
						return
					}
				}
			}
		}(id, member)
	}

	go r.runElectionTimer()
}

func (r *Raft) becomeLeader() {
	r.Type = LEADER

	r.logger.Info("became a leader", zap.String("ID", r.ID))

	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		r.logger.Info("sending heartbeats to the followers", zap.Any("member list", r.MemberIDs))
		r.sendHeartbeat()

		for range ticker.C {
			r.sendHeartbeat()

			r.mu.Lock()
			if r.Type != LEADER {
				r.mu.Unlock()
				return
			}
			r.mu.Unlock()
		}
	}()
}

func (r *Raft) sendHeartbeat() {
	r.mu.Lock()
	savedTerm := r.CurrentTerm

	ids := make([]string, 0, len(r.MemberIDs))
	for id := range r.MemberIDs {
		ids = append(ids, id)
	}
	r.mu.Unlock()

	for _, id := range ids {
		if id == r.ID {
			continue
		}

		go func(id string) {
			r.mu.Lock()
			member, ok := r.MemberIDs[id]
			r.mu.Unlock()
			if !ok {
				return
			}

			var c *rpc.Client
			if member.conn == nil {
				cli, err := rpc.DialHTTP("tcp", member.Address)
				if err != nil {
					r.logger.Error("node unreachable, removing node", zap.String("node id", id))
					if err := r.removeNode(id); err != nil {
						r.logger.Error("error removing node", zap.String("node id", id), zap.Error(err))
					}
					return
				}
				r.mu.Lock()
				member.conn = cli
				r.MemberIDs[id] = member
				r.mu.Unlock()
				c = member.conn
			} else {
				c = member.conn
			}

			if c == nil {
				return
			}

			r.mu.Lock()
			args := AppendEntriesArgs{
				Term:     savedTerm,
				LeaderID: r.ID,
				Members:  r.getMemberWithoutConnection(),
			}
			r.mu.Unlock()

			var res AppendEntriesRes
			if err := c.Call("Raft.AppendEntriesRPC", args, &res); err != nil {
				r.logger.Error("heartbeat call failed", zap.String("address", member.Address), zap.Error(err))
				if err := r.removeNode(id); err != nil {
					r.logger.Error("error removing node", zap.String("node id", id), zap.Error(err))
				}
				return
			}

			r.mu.Lock()
			if res.Term > r.CurrentTerm {
				r.logger.Info("follower has a greater term, becoming a follower")
				r.becomeFollower(res.Term)
			}
			r.mu.Unlock()
		}(id)
	}
}

func (r *Raft) becomeFollower(term int64) {
	r.logger.Info("became a follower", zap.String("ID", r.ID))

	r.Type = FOLLOWER
	r.CurrentTerm = term
	r.VotedFor = nil
	r.LastMessage = time.Now()

	go r.runElectionTimer()
}

func (r *Raft) getMemberWithoutConnection() map[string]string {
	mem := make(map[string]string)
	mem[r.ID] = r.saddr

	for key, val := range r.MemberIDs {
		mem[key] = val.Address
	}
	return mem
}

func (r *Raft) setMemberViaMap(mem map[string]string) {
	for id, addr := range mem {
		c, err := rpc.DialHTTP("tcp", addr)
		if err != nil {
			r.logger.Info("error connecting to the member", zap.String("memberID", id), zap.Error(err))
			r.MemberIDs[id] = Member{
				Address: addr,
				conn:    nil,
			}
			continue
		}

		r.MemberIDs[id] = Member{
			Address: addr,
			conn:    c,
		}
	}
}

func (r *Raft) removeNode(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.MemberIDs[id]; !ok {
		return errors.New("trying to remove non-existent node")
	}
	delete(r.MemberIDs, id)
	return nil
}

func (r *Raft) RequestVoteRPC(args RequestVoteArgs, res *RequestVoteRes) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.logger.Info("request vote", zap.Int("currentTerm", int(r.CurrentTerm)), zap.Stringp("votedFor", r.VotedFor))

	if args.Term > r.CurrentTerm {
		r.logger.Info("received a vote request of greater term, becoming follower")
		r.becomeFollower(args.Term)
	}

	if args.Term == r.CurrentTerm && (r.VotedFor == nil || *r.VotedFor == args.CandidateID) {
		res.VoteGranted = true
		r.VotedFor = &args.CandidateID
		r.LastMessage = time.Now()
	} else {
		res.VoteGranted = false
	}

	res.Term = r.CurrentTerm
	return nil
}

func (r *Raft) AppendEntriesRPC(args AppendEntriesArgs, res *AppendEntriesRes) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if args.Term < r.CurrentTerm {
		r.logger.Info("term out of date in append entries rpc")
		r.becomeFollower(args.Term)
		res.Success = false
		res.Term = r.CurrentTerm
		return nil
	}

	if args.Term > r.CurrentTerm {
		r.becomeFollower(args.Term)
	}

	if args.Term == r.CurrentTerm {
		if r.Type != FOLLOWER {
			r.logger.Info("received a append entries with an equal term, becoming follower", zap.String("id", r.ID), zap.String("address", r.saddr))
			r.becomeFollower(args.Term)
		}
		r.LastMessage = time.Now()

		// Check and update member list securely
		if args.Members != nil && r.membersChanged(args.Members) {
			r.updateMemberIDs(args.Members)
			r.logger.Info("updated local member list due to detected changes", zap.Any("Members", args.Members))
		}

		res.Success = true
	}

	res.Term = r.CurrentTerm
	return nil
}

// Helper: detect if members changed
func (r *Raft) membersChanged(newMembers map[string]string) bool {
	if len(newMembers) != len(r.MemberIDs) {
		return true
	}
	for id, addr := range newMembers {
		member, ok := r.MemberIDs[id]
		if !ok || member.Address != addr {
			return true
		}
	}
	return false
}

// Helper: update local member map with new members map
func (r *Raft) updateMemberIDs(newMembers map[string]string) {
	updated := make(map[string]Member)
	for id, addr := range newMembers {
		if existing, ok := r.MemberIDs[id]; ok {
			existing.Address = addr
			updated[id] = existing
		} else {
			updated[id] = Member{Address: addr, conn: nil}
		}
	}
	r.MemberIDs = updated
}

func (r *Raft) Join(args JoinClusterArgs, res *JoinClusterRes) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.logger.Info("join rpc called", zap.Any("args", args), zap.String("state", string(r.Type)))

	if r.Type == LEADER {
		r.MemberIDs[args.ID] = Member{
			Address: args.Address,
			conn:    nil,
		}

		res.Success = true
		res.Members = r.getMemberWithoutConnection()
		res.Term = r.CurrentTerm
		return nil
	}

	res.Success = true
	res.Members = nil
	return nil
}
