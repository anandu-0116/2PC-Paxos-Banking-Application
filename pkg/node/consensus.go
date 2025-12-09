package node

import (
	"context"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"banking/api"
	"banking/pkg/config"
	"banking/pkg/defs"
)

// Assigns sequence, broadcasts Accept, waits for Commit
func (n *Node) RunPaxosInstanceLocked(txn *api.Transaction, eType api.EntryType, forceSeq uint64) (bool, string, uint64) {
	var seq uint64

	if forceSeq > 0 {
		// Reusing sequence number for 2PC Commit Phase
		seq = forceSeq
	} else {
		// New seq no for 2PC Prepare phase or Normal txn
		seq = n.nextSeq + 1
		n.nextSeq++
	}

	entry := &api.LogEntry{
		SeqNum: seq,
		Ballot: n.ballot,
		Type:   eType,
		Txn:    txn,
	}
	n.log[seq] = entry

	n.persistLogEntry(entry)

	// broadcasting Accept
	n.mu.Unlock()
	accepted := n.broadcastAccept(entry)
	n.mu.Lock()

	if !accepted || n.isFailed {
		if forceSeq == 0 {
			n.nextSeq--
			delete(n.log, seq)
		}
		return false, "Consensus Failed", 0
	}

	// broadcasting COMMIT
	n.committed[seq] = true
	go n.broadcastCommit(entry)

	if forceSeq > 0 {
		n.applyEntry(entry)
		return true, "Phase 2 Applied", seq
	} else {
		success, msg := n.waitForExecution(seq)
		return success, msg, seq
	}
}

func (n *Node) broadcastAccept(entry *api.LogEntry) bool {
	votes := 1
	var wg sync.WaitGroup
	var mu sync.Mutex

	req := &api.AcceptReq{Ballot: entry.Ballot, Entry: entry}

	clusterPeerIDs := config.GetPeers(n.ID)

	for _, peerID := range clusterPeerIDs {
		peer, ok := n.Peers[peerID]
		if !ok {
			continue
		}

		wg.Add(1)
		go func(p api.NodeClient) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			resp, err := p.PaxosAccept(ctx, req)
			if err == nil && resp.Ack {
				mu.Lock()
				votes++
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()
	return votes >= 2
}

func (n *Node) broadcastCommit(entry *api.LogEntry) {
	req := &api.LearnReq{SeqNum: entry.SeqNum, Ballot: entry.Ballot}
	clusterPeerIDs := config.GetPeers(n.ID)

	for _, peerID := range clusterPeerIDs {
		peer, ok := n.Peers[peerID]
		if !ok {
			continue
		}

		go func(p api.NodeClient) {
			p.PaxosLearn(context.Background(), req)
		}(peer)
	}
}

func (n *Node) waitForExecution(targetSeq uint64) (bool, string) {
	start := time.Now()
	for n.execSeq < targetSeq {
		if time.Since(start) > 2*time.Second {
			return false, "Execution Timeout"
		}
		n.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
		n.mu.Lock()

		n.executeBatchLocked()
	}
	return true, "Executed"
}

func (n *Node) executeBatchLocked() {
	for {
		next := n.execSeq + 1
		if !n.committed[next] {
			break
		}
		entry, exists := n.log[next]
		if !exists {
			break
		}
		n.applyEntry(entry)
		n.execSeq = next
	}
}

func (n *Node) applyEntry(entry *api.LogEntry) {
	if entry.Txn == nil || entry.Txn.Id == "NO-OP" {
		return
	}

	txn := entry.Txn
	sender := fmt.Sprintf("%d", txn.Sender)
	receiver := fmt.Sprintf("%d", txn.Receiver)
	amt := txn.Amount

	shardS := n.GetCurrentShard(txn.Sender)
	shardR := n.GetCurrentShard(txn.Receiver)

	n.Data.Mu.Lock()
	defer n.Data.Mu.Unlock()

	n.LockTable.Mu.Lock()
	defer n.LockTable.Mu.Unlock()

	n.WAL.Mu.Lock()
	defer n.WAL.Mu.Unlock()

	switch entry.Type {

	case api.EntryType_NORMAL:
		switch txn.Type {
		case api.TxnType_TRANSFER:
			if n.Data.Balances[sender] >= amt {
				n.Data.Balances[sender] -= amt
				n.persistBalance(sender, n.Data.Balances[sender])

				if shardR == n.ClusterID {
					n.Data.Balances[receiver] += amt
					n.persistBalance(receiver, n.Data.Balances[receiver])
				}
				log.Printf("[n%d] EXEC TRANSFER: %s -> %s ($%d)", n.ID, sender, receiver, amt)
			}
			delete(n.LockTable.Locks, sender)
			if shardR == n.ClusterID {
				delete(n.LockTable.Locks, receiver)
			}

		// SmallBank stuff
		case api.TxnType_AMALGAMATE:
			balS := n.Data.Balances[sender]

			n.Data.Balances[sender] = 0
			n.persistBalance(sender, 0)

			if shardR == n.ClusterID {
				n.Data.Balances[receiver] += balS
				n.persistBalance(receiver, n.Data.Balances[receiver])
			}
			log.Printf("[n%d] EXEC AMALGAMATE: %s ($%d) -> %s", n.ID, sender, balS, receiver)

			delete(n.LockTable.Locks, sender)
			if shardR == n.ClusterID {
				delete(n.LockTable.Locks, receiver)
			}

		case api.TxnType_WRITE_CHECK:
			if n.Data.Balances[sender] >= amt {
				n.Data.Balances[sender] -= amt
				n.persistBalance(sender, n.Data.Balances[sender])
				log.Printf("[n%d] EXEC WRITE_CHECK: %s -= %d", n.ID, sender, amt)
			}
			delete(n.LockTable.Locks, sender)

		case api.TxnType_DEPOSIT_CHECKING:
			n.Data.Balances[sender] += amt
			n.persistBalance(sender, n.Data.Balances[sender])
			log.Printf("[n%d] EXEC DEPOSIT: %s += %d", n.ID, sender, amt)
			delete(n.LockTable.Locks, sender)

		case api.TxnType_TRANSACT_SAVINGS:
			n.Data.Balances[sender] += amt
			n.persistBalance(sender, n.Data.Balances[sender])
			log.Printf("[n%d] EXEC TRANSACT_SAVINGS: %s += %d", n.ID, sender, amt)
			delete(n.LockTable.Locks, sender)
		}

	// 2PC Prepare Phase
	case api.EntryType_PREPARE_REQ:
		// Lock, Backup to WAL, execute temporarily

		targetAcct := ""
		isSender := (shardS == n.ClusterID)

		if isSender {
			targetAcct = sender
		} else {
			targetAcct = receiver
		}

		n.LockTable.Locks[targetAcct] = txn.Id

		// to create wal entry for undo
		prevBal := n.Data.Balances[targetAcct]
		n.WAL.Logs[txn.Id] = defs.UndoLogEntry{
			Account:      targetAcct,
			PrevBalance:  prevBal,
			IsLockHolder: true,
		}

		// applying changes tentatively
		if txn.Type == api.TxnType_AMALGAMATE {
			if isSender {
				log.Printf("[n%d] 2PC PREPARED AMALGAMATE (Sender): %s -> 0 (Was %d)", n.ID, sender, prevBal)
				n.Data.Balances[sender] = 0
			} else {
				n.Data.Balances[receiver] += amt
				log.Printf("[n%d] 2PC PREPARED AMALGAMATE (Receiver): %s += %d", n.ID, receiver, amt)
			}
		} else {
			if isSender {
				if n.Data.Balances[sender] >= amt {
					n.Data.Balances[sender] -= amt
					log.Printf("[n%d] 2PC PREPARED (Sender): %s -= %d", n.ID, sender, amt)
				}
			} else {
				n.Data.Balances[receiver] += amt
				log.Printf("[n%d] 2PC PREPARED (Receiver): %s += %d", n.ID, receiver, amt)
			}
		}

		n.persistBalance(targetAcct, n.Data.Balances[targetAcct])

	// 2PC Commit Phase
	case api.EntryType_COMMIT_REQ:
		// Changes already applied. Clear WAL. Unlock.

		log.Printf("[n%d] 2PC COMMIT: Txn %s", n.ID, txn.Id)

		// Remove WAL
		delete(n.WAL.Logs, txn.Id)

		// Unlock
		if shardS == n.ClusterID {
			delete(n.LockTable.Locks, sender)
		} else {
			delete(n.LockTable.Locks, receiver)
		}

	// 2PC Abort Phase
	case api.EntryType_ABORT_REQ:
		// Revert changes using WAL. Unlock.

		log.Printf("[n%d] 2PC ABORT: Txn %s", n.ID, txn.Id)

		undo, ok := n.WAL.Logs[txn.Id]
		if ok {
			// Restore Balance
			n.Data.Balances[undo.Account] = undo.PrevBalance
			n.persistBalance(undo.Account, undo.PrevBalance)
			delete(n.WAL.Logs, txn.Id)
		}

		// Unlock
		if shardS == n.ClusterID {
			delete(n.LockTable.Locks, sender)
		} else {
			delete(n.LockTable.Locks, receiver)
		}
	}
}

func (n *Node) persistBalance(acct string, bal uint64) {
	_, err := n.db.Exec(`INSERT OR REPLACE INTO accounts (account_name, balance) VALUES (?, ?)`, acct, bal)
	if err != nil {
		log.Printf("[n%d] DB WRITE ERROR: %v", n.ID, err)
	}
}

// Leader Election Logic
func (n *Node) startElection() {
	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return
	}

	// increment ballot number and then send prepare
	nextN := n.ballot.N + 1
	if n.promisedBallot.N >= nextN {
		nextN = n.promisedBallot.N + 1
	}

	myBallot := &api.Ballot{
		N:      nextN,
		NodeId: uint32(n.ID),
	}
	n.promisedBallot = myBallot
	n.mu.Unlock()

	log.Printf("[n%d] STARTING ELECTION (Ballot %d.%d)", n.ID, myBallot.N, myBallot.NodeId)

	var (
		mu       sync.Mutex
		promises []*api.PrepareRes
		wg       sync.WaitGroup
	)
	req := &api.PrepareReq{Ballot: myBallot}

	votes := 1
	n.mu.Lock()
	myLog := n.getLogSlice()
	n.mu.Unlock()
	promises = append(promises, &api.PrepareRes{Ack: true, Entries: myLog})

	clusterPeerIDs := config.GetPeers(n.ID)

	for _, peerID := range clusterPeerIDs {
		peer, ok := n.Peers[peerID]
		if !ok {
			continue
		}

		wg.Add(1)
		go func(p api.NodeClient) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			res, err := p.PaxosPrepare(ctx, req)
			if err == nil && res.Ack {
				mu.Lock()
				promises = append(promises, res)
				votes++
				mu.Unlock()
			}
		}(peer)
	}
	wg.Wait()

	if votes < (len(clusterPeerIDs)+1)/2+1 {
		return // Election failed
	}

	// Election Won and we will construct NEW-VIEW
	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return
	}

	newViewLog := n.constructNewViewLog(promises)

	var summary []string
	for _, e := range newViewLog {
		txnDetails := "no-op"
		if e.Txn != nil && e.Txn.Id != "NO-OP" {
			txnDetails = fmt.Sprintf("(%d, %d, %d)", e.Txn.Sender, e.Txn.Receiver, e.Txn.Amount)

			if e.Type == api.EntryType_PREPARE_REQ {
				txnDetails += " [PREPARE]"
			} else if e.Type == api.EntryType_COMMIT_REQ {
				txnDetails += " [COMMIT]"
			} else if e.Type == api.EntryType_ABORT_REQ {
				txnDetails += " [ABORT]"
			}
		}

		entryStr := fmt.Sprintf("<ACCEPT, (%d,%d), %d, %s>",
			myBallot.N, myBallot.NodeId, e.SeqNum, txnDetails)

		summary = append(summary, entryStr)
	}

	event := &api.ViewEvent{
		NodeId:     uint32(n.ID),
		Ballot:     myBallot,
		LogSummary: summary,
	}

	n.ViewHistoryMu.Lock()
	n.ViewHistory = append(n.ViewHistory, event)
	n.ViewHistoryMu.Unlock()

	// Become Leader
	n.ballot = myBallot
	n.isLeader = true
	n.leaderID = n.ID
	n.lastHeartbeat = time.Now()

	// update own log to new view
	for _, e := range newViewLog {
		n.log[e.SeqNum] = e
		if e.SeqNum > n.nextSeq {
			n.nextSeq = e.SeqNum
		}
	}

	log.Printf("[n%d] WON ELECTION. NewView has %d entries. Syncing Followers...", n.ID, len(newViewLog))
	n.mu.Unlock()

	for _, e := range newViewLog {
		e.Ballot = myBallot

		if n.broadcastAccept(e) {
			n.mu.Lock()
			n.committed[e.SeqNum] = true
			go n.broadcastCommit(e)

			if e.SeqNum <= n.execSeq && e.Type != api.EntryType_NORMAL {
				log.Printf("[n%d] RE-APPLYING Seq %d (Type %d) from NewView", n.ID, e.SeqNum, e.Type)
				n.applyEntry(e)
			}

			n.mu.Unlock()
		}
	}

	n.mu.Lock()
	n.executeBatchLocked()
	n.mu.Unlock()
}

// Merges logs, resolves conflicts by highest ballot, fills gaps with NO-OP
func (n *Node) constructNewViewLog(promises []*api.PrepareRes) []*api.LogEntry {
	merged := make(map[uint64]*api.LogEntry)
	var maxSeq uint64 = 0

	for _, p := range promises {
		for _, e := range p.Entries {
			if e.SeqNum > maxSeq {
				maxSeq = e.SeqNum
			}

			curr, exists := merged[e.SeqNum]
			// If we have two entries for same SeqNum, we keep one with higher Ballot
			if !exists {
				merged[e.SeqNum] = e
			} else {
				if isBallotHigher(e.Ballot, curr.Ballot) {
					merged[e.SeqNum] = e
				} else if e.Ballot.N == curr.Ballot.N && e.Ballot.NodeId == curr.Ballot.NodeId {
					// if we have same Ballot no we prefer onw with COMMIT/ABORT over PREPARE
					if e.Type > curr.Type {
						merged[e.SeqNum] = e
					}
				}
			}
		}
	}

	finalLog := make([]*api.LogEntry, 0)
	for i := uint64(1); i <= maxSeq; i++ {
		if entry, ok := merged[i]; ok {
			finalLog = append(finalLog, entry)
		} else {
			noOp := &api.LogEntry{
				SeqNum: i,
				Ballot: n.ballot,
				Type:   api.EntryType_NORMAL,
				Txn:    &api.Transaction{Id: "NO-OP", Sender: 0, Receiver: 0, Amount: 0},
			}
			finalLog = append(finalLog, noOp)
		}
	}

	sort.Slice(finalLog, func(i, j int) bool { return finalLog[i].SeqNum < finalLog[j].SeqNum })
	return finalLog
}

func (n *Node) getLogSlice() []*api.LogEntry {
	res := []*api.LogEntry{}
	for _, e := range n.log {
		res = append(res, e)
	}
	return res
}

func (n *Node) persistLogEntry(entry *api.LogEntry) {
	reqStr := fmt.Sprintf("%d|%s|%d|%d|%d",
		entry.Type, entry.Txn.Id, entry.Txn.Sender, entry.Txn.Receiver, entry.Txn.Amount)

	query := `INSERT INTO paxos_log (seq_num, ballot_n, ballot_id, request) VALUES (?, ?, ?, ?)`

	_, err := n.db.Exec(query, entry.SeqNum, entry.Ballot.N, entry.Ballot.NodeId, reqStr)
	if err != nil {
		log.Printf("DB Write Warn: %v", err)
	}
}
