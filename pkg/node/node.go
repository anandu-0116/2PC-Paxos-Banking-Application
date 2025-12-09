package node

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"

	"banking/api"
	"banking/pkg/config"
	"banking/pkg/defs"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	_ "github.com/mattn/go-sqlite3"
)

const (
	HeartbeatInterval = 100 * time.Millisecond
)

type TxnRequestWrapper struct {
	Req      *api.ClientRequest
	RespChan chan *api.ClientReply // Channel to send result back to gRPC handler
	Epoch    uint64                // to track the set which the request belongs to
}

type Node struct {
	api.UnimplementedNodeServer
	ID        int
	ClusterID int
	Peers     map[int]api.NodeClient

	LockTable *defs.LockTable
	Data      *defs.ShardData
	WAL       *defs.WAL
	db        *sql.DB

	txnQueue chan *TxnRequestWrapper

	executedTxns map[string]bool
	preparedTxns map[string]bool

	// Map to track 2PC Sequence Numbers
	twoPCSeq map[string]uint64

	mu             sync.Mutex
	ballot         *api.Ballot
	promisedBallot *api.Ballot

	isLeader bool
	leaderID int

	log       map[uint64]*api.LogEntry
	committed map[uint64]bool
	nextSeq   uint64
	execSeq   uint64

	lastHeartbeat time.Time
	isFailed      bool
	stopCh        chan struct{}

	// for resharding purposes
	ShardMap   map[uint64]int
	ShardMapMu sync.RWMutex

	// for tracking view changes
	ViewHistory   []*api.ViewEvent
	ViewHistoryMu sync.Mutex

	epoch uint64
}

func NewNode(id int) *Node {
	n := &Node{
		ID:        id,
		ClusterID: config.GetClusterID(id),
		Peers:     make(map[int]api.NodeClient),
		LockTable: defs.NewLockTable(),
		Data:      &defs.ShardData{Balances: make(map[string]uint64)},
		WAL:       &defs.WAL{Logs: make(map[string]defs.UndoLogEntry)},

		txnQueue: make(chan *TxnRequestWrapper, 50000),

		executedTxns: make(map[string]bool),
		preparedTxns: make(map[string]bool),

		twoPCSeq: make(map[string]uint64),

		ballot:         &api.Ballot{N: 0, NodeId: uint32(id)},
		promisedBallot: &api.Ballot{N: 0, NodeId: 0},

		log:       make(map[uint64]*api.LogEntry),
		committed: make(map[uint64]bool),
		stopCh:    make(chan struct{}),
		ShardMap:  make(map[uint64]int),
	}

	// init DB
	dbName := fmt.Sprintf("node_%d.db", id)
	db, _ := sql.Open("sqlite3", dbName)
	n.db = db
	n.initDB()

	// init balances of 10
	start := (n.ClusterID-1)*3000 + 1
	end := n.ClusterID * 3000
	for i := start; i <= end; i++ {
		n.Data.Balances[fmt.Sprintf("%d", i)] = 10
	}

	n.initPeers()

	go n.HeartbeatTicker()
	go n.ElectionTicker()

	go n.processQueue()

	return n
}

func (n *Node) initPeers() {
	for i := 1; i <= 9; i++ {
		if i == n.ID {
			continue
		}
		addr := config.GetNodeAddress(i)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Printf("Failed to dial n%d: %v", i, err)
			continue
		}
		n.Peers[i] = api.NewNodeClient(conn)
	}
}

func (n *Node) initDB() {
	n.db.Exec("DROP TABLE IF EXISTS paxos_log")
	n.db.Exec("DROP TABLE IF EXISTS accounts")

	n.db.Exec(`CREATE TABLE IF NOT EXISTS paxos_log (
		seq_num INTEGER, 
		ballot_n INTEGER, 
		ballot_id INTEGER, 
		request BLOB,
		PRIMARY KEY (seq_num, request) -- Composite Key to allow same SeqNum with different Request Types
	)`)

	n.db.Exec(`CREATE TABLE IF NOT EXISTS accounts (
		account_name TEXT PRIMARY KEY, 
		balance INTEGER
	)`)
}

// goroutine to process transaction requests from the queue
func (n *Node) processQueue() {
	for {
		select {
		case <-n.stopCh:
			return
		case wrapper := <-n.txnQueue:
			n.mu.Lock()
			// to discard request if it belongs to an old test set.
			if wrapper.Epoch != n.epoch {
				n.mu.Unlock()
				continue
			}
			if n.isFailed {
				n.mu.Unlock()
				wrapper.RespChan <- &api.ClientReply{Success: false, Message: "Node Failed"}
				continue
			}
			if !n.isLeader {
				lid := n.leaderID
				n.mu.Unlock()
				wrapper.RespChan <- &api.ClientReply{Success: false, Message: fmt.Sprintf("Not Leader. Try n%d", lid)}
				continue
			}
			n.mu.Unlock()

			resp, shouldRetry := n.processTxnAttempt(wrapper.Req)

			if shouldRetry {
				go func(w *TxnRequestWrapper) {
					time.Sleep(100 * time.Millisecond)
					n.txnQueue <- w
				}(wrapper)
			} else {
				wrapper.RespChan <- resp
			}
		}
	}
}

// entry point for cleint requests
func (n *Node) SubmitTransaction(ctx context.Context, req *api.ClientRequest) (*api.ClientReply, error) {
	if req.Txn != nil {
		req.Txn.Type = req.Type
	}

	if req.Type == api.TxnType_BALANCE {
		n.Data.Mu.RLock()
		defer n.Data.Mu.RUnlock()
		sender := fmt.Sprintf("%d", req.Txn.Sender)
		if n.GetCurrentShard(req.Txn.Sender) != n.ClusterID {
			return &api.ClientReply{Success: false, Message: "Wrong Shard"}, nil
		}
		return &api.ClientReply{Success: true, Balance: n.Data.Balances[sender]}, nil
	}

	n.mu.Lock()
	if !n.isLeader {
		lid := n.leaderID
		n.mu.Unlock()
		return &api.ClientReply{Success: false, Message: fmt.Sprintf("Not Leader. Try n%d", lid)}, nil
	}
	currentEpoch := n.epoch
	n.mu.Unlock()

	respChan := make(chan *api.ClientReply, 1)

	select {
	case n.txnQueue <- &TxnRequestWrapper{Req: req, RespChan: respChan, Epoch: currentEpoch}:
	default:
		return nil, fmt.Errorf("transaction queue full")
	}

	select {
	case resp := <-respChan:
		return resp, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("request context cancelled")
	}
}

// for a single transacton attempt
func (n *Node) processTxnAttempt(req *api.ClientRequest) (*api.ClientReply, bool) {
	txn := req.Txn
	sender := fmt.Sprintf("%d", txn.Sender)
	receiver := fmt.Sprintf("%d", txn.Receiver)
	senderShard := n.GetCurrentShard(txn.Sender)
	receiverShard := n.GetCurrentShard(txn.Receiver)

	isMultiAccount := (req.Type == api.TxnType_TRANSFER || req.Type == api.TxnType_AMALGAMATE)

	if !isMultiAccount || (senderShard == receiverShard) {
		n.LockTable.Mu.Lock()

		// Lock Sender
		if _, ls := n.LockTable.Locks[sender]; ls && n.LockTable.Locks[sender] != txn.Id {
			n.LockTable.Mu.Unlock()
			return nil, true // Retry
		}

		// Lock Receiver (if Multi-Account)
		if isMultiAccount {
			if _, lr := n.LockTable.Locks[receiver]; lr && n.LockTable.Locks[receiver] != txn.Id {
				n.LockTable.Mu.Unlock()
				return nil, true // Retry
			}
			n.LockTable.Locks[receiver] = txn.Id
		}

		n.LockTable.Locks[sender] = txn.Id
		n.LockTable.Mu.Unlock()

		n.mu.Lock()
		if n.executedTxns[txn.Id] {
			n.mu.Unlock()
			return &api.ClientReply{Success: true, Message: "Already Executed"}, false
		}

		success, msg, _ := n.RunPaxosInstanceLocked(req.Txn, api.EntryType_NORMAL, 0)
		n.mu.Unlock()

		if !success {
			return nil, true
		}
		return &api.ClientReply{Success: success, Message: msg}, false
	}

	// for cross-shard 2PC
	n.LockTable.Mu.Lock()
	if _, locked := n.LockTable.Locks[sender]; locked && n.LockTable.Locks[sender] != txn.Id {
		n.LockTable.Mu.Unlock()
		return nil, true // Retry
	}

	if req.Type == api.TxnType_TRANSFER {
		n.Data.Mu.RLock()
		if n.Data.Balances[sender] < txn.Amount && !n.preparedTxns[txn.Id] {
			n.Data.Mu.RUnlock()
			n.LockTable.Mu.Unlock()
			return &api.ClientReply{Success: false, Message: "Insufficient Funds"}, false
		}
		n.Data.Mu.RUnlock()
	}

	n.LockTable.Locks[sender] = txn.Id
	n.LockTable.Mu.Unlock()

	n.mu.Lock()
	if n.executedTxns[txn.Id] {
		n.mu.Unlock()
		return &api.ClientReply{Success: true, Message: "Already Executed"}, false
	}

	var usedSeq uint64
	if n.preparedTxns[txn.Id] {
		usedSeq = n.twoPCSeq[txn.Id]
	} else {
		success, _, seq := n.RunPaxosInstanceLocked(txn, api.EntryType_PREPARE_REQ, 0)
		if !success {
			n.mu.Unlock()
			return nil, true // Retry
		}
		n.preparedTxns[txn.Id] = true
		n.twoPCSeq[txn.Id] = seq
		usedSeq = seq
	}

	n.mu.Unlock()
	participantLeaderID := config.GetLeaderID(receiverShard)

	partReq := &api.TwoPCRequest{Txn: txn, CoordinatorCluster: uint32(n.ClusterID)}
	conn := n.Peers[participantLeaderID]

	ctxRem, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	partReply, err := conn.TwoPCPrepare(ctxRem, partReq)

	shouldAbortForNow := false
	decision := false

	if err != nil {
		shouldAbortForNow = true
	} else if !partReply.Ack {
		if partReply.Message == "Locked" || partReply.Message == "Consensus Failed" || partReply.Message == "Not Leader" {
			shouldAbortForNow = true
		} else {
			decision = false
		}
	} else {
		decision = true // Success
	}

	n.mu.Lock()

	// If we need to retry later, we force an ABORT now to clean up state
	if shouldAbortForNow {
		n.RunPaxosInstanceLocked(txn, api.EntryType_ABORT_REQ, usedSeq)

		delete(n.executedTxns, txn.Id)
		delete(n.preparedTxns, txn.Id)

		n.mu.Unlock()
		return nil, true // RETRY
	}

	// for COMMIT/ABORT
	entryType := api.EntryType_ABORT_REQ
	if decision {
		entryType = api.EntryType_COMMIT_REQ
	}

	successDec, msgDec, _ := n.RunPaxosInstanceLocked(txn, entryType, usedSeq)
	n.mu.Unlock()

	decReq := &api.TwoPCDecisionReq{Txn: txn, Commit: decision}
	go func() {
		ctxD, cancelD := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancelD()
		conn.TwoPCDecision(ctxD, decReq)
	}()

	if !decision || !successDec {
		return &api.ClientReply{Success: false, Message: "Transaction Aborted"}, false
	}
	return &api.ClientReply{Success: true, Message: msgDec}, false
}

func (n *Node) TwoPCPrepare(ctx context.Context, req *api.TwoPCRequest) (*api.TwoPCReply, error) {
	n.mu.Lock()
	if !n.isLeader {
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: false, Message: "Not Leader"}, nil
	}

	if n.preparedTxns[req.Txn.Id] {
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: true}, nil
	}

	receiver := fmt.Sprintf("%d", req.Txn.Receiver)

	n.LockTable.Mu.Lock()
	if _, locked := n.LockTable.Locks[receiver]; locked {
		n.LockTable.Mu.Unlock()
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: false, Message: "Locked"}, nil
	}

	n.LockTable.Locks[receiver] = req.Txn.Id
	n.LockTable.Mu.Unlock()

	success, _, usedSeq := n.RunPaxosInstanceLocked(req.Txn, api.EntryType_PREPARE_REQ, 0)
	if success {
		n.twoPCSeq[req.Txn.Id] = usedSeq

		n.mu.Unlock()
		return &api.TwoPCReply{Ack: true}, nil
	}

	n.LockTable.Mu.Lock()
	if n.LockTable.Locks[receiver] == req.Txn.Id {
		delete(n.LockTable.Locks, receiver)
	}
	n.LockTable.Mu.Unlock()

	n.mu.Unlock()

	return &api.TwoPCReply{Ack: false, Message: "Consensus Failed"}, nil
}

func (n *Node) TwoPCDecision(ctx context.Context, req *api.TwoPCDecisionReq) (*api.TwoPCReply, error) {
	n.mu.Lock()
	if !n.isLeader {
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: false}, nil
	}

	if n.executedTxns[req.Txn.Id] {
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: true}, nil
	}

	seq, ok := n.twoPCSeq[req.Txn.Id]
	if !ok {
		n.mu.Unlock()
		return &api.TwoPCReply{Ack: false, Message: "Unknown Txn ID"}, nil
	}

	eType := api.EntryType_COMMIT_REQ
	if !req.Commit {
		eType = api.EntryType_ABORT_REQ
	}

	success, _, _ := n.RunPaxosInstanceLocked(req.Txn, eType, seq)

	delete(n.twoPCSeq, req.Txn.Id)

	n.mu.Unlock()
	return &api.TwoPCReply{Ack: success}, nil
}

func (n *Node) GetCurrentShard(accountID uint64) int {
	n.ShardMapMu.RLock()
	defer n.ShardMapMu.RUnlock()

	// Check dynamic map first - resharding
	if cluster, ok := n.ShardMap[accountID]; ok {
		return cluster
	}
	// Fallback to static config
	return config.GetShardID(accountID)
}

func (n *Node) GetViewHistory(ctx context.Context, req *api.GetViewHistoryRequest) (*api.GetViewHistoryReply, error) {
	n.ViewHistoryMu.Lock()
	defer n.ViewHistoryMu.Unlock()

	return &api.GetViewHistoryReply{Events: n.ViewHistory}, nil
}
