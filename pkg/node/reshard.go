package node

import (
	"banking/api"
	"context"
	"fmt"
)

func (n *Node) MigrateExport(ctx context.Context, req *api.MigrateExportRequest) (*api.MigrateExportReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Data.Mu.Lock()
	defer n.Data.Mu.Unlock()

	acct := fmt.Sprintf("%d", req.AccountId)

	bal, exists := n.Data.Balances[acct]
	if !exists {
		return &api.MigrateExportReply{Found: false}, nil
	}

	delete(n.Data.Balances, acct)

	n.db.Exec("DELETE FROM accounts WHERE account_name = ?", acct)

	return &api.MigrateExportReply{Found: true, Balance: bal}, nil
}

func (n *Node) MigrateImport(ctx context.Context, req *api.MigrateImportRequest) (*api.MigrateImportReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Data.Mu.Lock()
	defer n.Data.Mu.Unlock()

	acct := fmt.Sprintf("%d", req.AccountId)

	n.Data.Balances[acct] = req.Balance

	n.persistBalance(acct, req.Balance)

	return &api.MigrateImportReply{Ack: true}, nil
}

func (n *Node) UpdateShardMap(ctx context.Context, req *api.UpdateMapRequest) (*api.UpdateMapReply, error) {
	n.ShardMapMu.Lock()
	defer n.ShardMapMu.Unlock()

	if n.ShardMap == nil {
		n.ShardMap = make(map[uint64]int)
	}

	for acct, cluster := range req.NewShards {
		n.ShardMap[acct] = int(cluster)
	}

	return &api.UpdateMapReply{Ack: true}, nil
}
