package node

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"banking/api"
)

// to send an empty Accept message every 100ms to let followers know the leader is still alive.
func (n *Node) HeartbeatTicker() {
	for {
		select {
		case <-n.stopCh:
			return
		case <-time.After(100 * time.Millisecond):
			n.mu.Lock()
			if n.isFailed {
				n.mu.Unlock()
				continue
			}
			if n.isLeader {
				hb := &api.LogEntry{SeqNum: 0, Ballot: n.ballot}
				n.mu.Unlock()
				n.broadcastAccept(hb)
			} else {
				n.mu.Unlock()
			}
		}
	}
}

func (n *Node) ElectionTicker() {
	for {
		timeout := time.Duration(300+rand.Intn(500)) * time.Millisecond

		select {
		case <-n.stopCh:
			return
		case <-time.After(timeout):
			n.mu.Lock()
			if n.isFailed || n.isLeader {
				n.mu.Unlock()
				continue
			}

			if time.Since(n.lastHeartbeat) > timeout {
				n.mu.Unlock()
				// detected leader failure, so started new election
				n.startElection()
			} else {
				n.mu.Unlock()
			}
		}
	}
}

// RPC Handlers

func (n *Node) PaxosPrepare(ctx context.Context, req *api.PrepareReq) (*api.PrepareRes, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed {
		return nil, fmt.Errorf("node %d failed", n.ID)
	}

	if isBallotHigher(req.Ballot, n.promisedBallot) {
		n.promisedBallot = req.Ballot
		n.isLeader = false
		n.leaderID = int(req.Ballot.NodeId)
		n.lastHeartbeat = time.Now()

		return &api.PrepareRes{
			Ack:     true,
			Entries: n.getLogSlice(),
		}, nil
	}

	return &api.PrepareRes{Ack: false}, nil
}

func (n *Node) PaxosAccept(ctx context.Context, req *api.AcceptReq) (*api.AcceptRes, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed {
		return nil, fmt.Errorf("failed")
	}

	if isBallotHigher(n.promisedBallot, req.Ballot) {
		return &api.AcceptRes{Ack: false}, nil
	}

	if isBallotHigherOrEqual(req.Ballot, n.ballot) {
		n.ballot = req.Ballot
		n.promisedBallot = req.Ballot

		if req.Ballot.NodeId != uint32(n.ID) {
			n.isLeader = false
			n.leaderID = int(req.Ballot.NodeId)
		}

		n.lastHeartbeat = time.Now()

		if req.Entry.SeqNum > 0 {
			n.log[req.Entry.SeqNum] = req.Entry
			if req.Entry.SeqNum > n.nextSeq {
				n.nextSeq = req.Entry.SeqNum
			}
		}
		return &api.AcceptRes{Ack: true}, nil
	}

	return &api.AcceptRes{Ack: false}, nil
}

// to mark entry as committed and triggers execution
func (n *Node) PaxosLearn(ctx context.Context, req *api.LearnReq) (*api.LearnRes, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed {
		return nil, fmt.Errorf("node %d failed", n.ID)
	}

	if isBallotHigherOrEqual(req.Ballot, n.ballot) {
		n.ballot = req.Ballot
		n.isLeader = false
		n.leaderID = int(req.Ballot.NodeId)
		n.lastHeartbeat = time.Now()
	}

	if n.committed == nil {
		n.committed = make(map[uint64]bool)
	}
	n.committed[req.SeqNum] = true

	// Conditional Re-execution for 2PC entries
	if req.SeqNum <= n.execSeq {
		if entry, exists := n.log[req.SeqNum]; exists {
			// we re-execute only 2PC entries and not normal intra-shard transactions for commit/abort
			if entry.Type != api.EntryType_NORMAL {
				n.applyEntry(entry)
			}
		}
	}

	n.executeBatchLocked()

	return &api.LearnRes{Ack: true}, nil
}

// Helpers
func isBallotHigher(a, b *api.Ballot) bool {
	if a.N > b.N {
		return true
	}
	if a.N == b.N && a.NodeId > b.NodeId {
		return true
	}
	return false
}

func isBallotHigherOrEqual(a, b *api.Ballot) bool {
	if a.N > b.N {
		return true
	}
	if a.N == b.N && a.NodeId >= b.NodeId {
		return true
	}
	return false
}
