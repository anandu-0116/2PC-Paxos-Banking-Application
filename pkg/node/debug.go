package node

import (
	"context"
	"fmt"

	"banking/api"

	"google.golang.org/protobuf/types/known/emptypb"
)

func (n *Node) PrintDB(ctx context.Context, _ *emptypb.Empty) (*api.PrintDBReply, error) {
	n.Data.Mu.RLock()
	defer n.Data.Mu.RUnlock()

	n.LockTable.Mu.Lock()
	defer n.LockTable.Mu.Unlock()

	n.WAL.Mu.Lock()
	defer n.WAL.Mu.Unlock()

	rows, err := n.db.Query("SELECT account_name, balance FROM accounts")
	if err != nil {
		return nil, fmt.Errorf("query failed: %v", err)
	}
	defer rows.Close()

	balances := make(map[string]uint64)
	for rows.Next() {
		var acct string
		var bal uint64
		if err := rows.Scan(&acct, &bal); err == nil {
			if txnID, locked := n.LockTable.Locks[acct]; locked {
				if undoEntry, exists := n.WAL.Logs[txnID]; exists {
					if undoEntry.Account == acct {
						bal = undoEntry.PrevBalance
					}
				}
			}

			balances[acct] = bal
		}
	}
	return &api.PrintDBReply{Balances: balances}, nil
}

func (n *Node) GetBalance(ctx context.Context, req *api.GetBalanceRequest) (*api.GetBalanceReply, error) {
	n.LockTable.Mu.Lock()
	defer n.LockTable.Mu.Unlock()
	n.WAL.Mu.Lock()
	defer n.WAL.Mu.Unlock()

	acct := fmt.Sprintf("%d", req.AccountId)
	var bal uint64

	err := n.db.QueryRow("SELECT balance FROM accounts WHERE account_name = ?", acct).Scan(&bal)
	if err != nil {
		return &api.GetBalanceReply{Balance: 10, Found: false}, nil
	}

	if txnID, locked := n.LockTable.Locks[acct]; locked {
		if undoEntry, exists := n.WAL.Logs[txnID]; exists {
			if undoEntry.Account == acct {
				bal = undoEntry.PrevBalance
			}
		}
	}

	return &api.GetBalanceReply{Balance: bal, Found: true}, nil
}
