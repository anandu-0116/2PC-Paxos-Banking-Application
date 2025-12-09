package node

import (
	"banking/api"
	"banking/pkg/config"
	"context"
	"fmt"
	"log"
	"time"
)

func (n *Node) Reset(ctx context.Context, req *api.ResetRequest) (*api.ResetReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.epoch++

	n.executedTxns = make(map[string]bool)
	n.preparedTxns = make(map[string]bool)
	n.twoPCSeq = make(map[string]uint64)

	n.log = make(map[uint64]*api.LogEntry)
	n.committed = make(map[uint64]bool)
	n.nextSeq = 0
	n.execSeq = 0

	n.ballot = &api.Ballot{N: 0, NodeId: uint32(n.ID)}
	n.promisedBallot = &api.Ballot{N: 0, NodeId: 0}
	n.isFailed = false

	leader := config.GetLeaderID(n.ClusterID)
	n.leaderID = leader
	n.lastHeartbeat = time.Now()

	if n.ID == leader {
		n.isLeader = true
		n.ballot = &api.Ballot{N: 1, NodeId: uint32(n.ID)}
	} else {
		n.isLeader = false
	}

	n.db.Exec("DELETE FROM accounts")

	n.db.Exec("DELETE FROM paxos_log")

	n.Data.Mu.Lock()
	n.Data.Balances = make(map[string]uint64)

	for i := 1; i <= 9000; i++ {
		if n.GetCurrentShard(uint64(i)) == n.ClusterID {
			acct := fmt.Sprintf("%d", i)
			n.Data.Balances[acct] = 10
		}
	}
	n.Data.Mu.Unlock()

	n.LockTable.Mu.Lock()
	n.LockTable.Locks = make(map[string]string)
	n.LockTable.Mu.Unlock()

	n.ViewHistoryMu.Lock()
	n.ViewHistory = make([]*api.ViewEvent, 0)
	n.ViewHistoryMu.Unlock()

	return &api.ResetReply{Ack: true}, nil
}

func (n *Node) SimulateFailure(ctx context.Context, req *api.FailRequest) (*api.FailReply, error) {
	n.mu.Lock()
	n.isFailed = true
	n.mu.Unlock()
	return &api.FailReply{Ack: true}, nil
}

func (n *Node) SimulateRecovery(ctx context.Context, req *api.RecoverRequest) (*api.RecoverReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.isFailed = false

	n.isLeader = false
	n.lastHeartbeat = time.Now()

	log.Printf("[n%d] RECOVERED. Stepping down to Follower state.", n.ID)

	return &api.RecoverReply{Ack: true}, nil
}
