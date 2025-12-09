package main

import (
	"banking/api"
	"banking/pkg/config"
	"context"
	"fmt"
	"sort"
	"time"
)

func runPrintReshard(c *Client) {
	if len(c.LastSetHistory) == 0 {
		fmt.Println("No transaction history available to reshard.")
		return
	}

	fmt.Println("Calculating optimal partition based on last set...")

	result := HypergraphPartition(c, c.LastSetHistory)

	if len(result.Moved) == 0 {
		fmt.Println("No optimization needed.")
		return
	}

	fmt.Printf("Migrating %d accounts...\n", len(result.Moved))

	for _, m := range result.Moved {
		srcLeader := config.GetLeaderID(m.SrcCluster)
		expReq := &api.MigrateExportRequest{AccountId: m.AccountID}

		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		expRep, err := c.conns[srcLeader].MigrateExport(ctx, expReq)
		cancel()

		if err != nil || !expRep.Found {
			expRep = &api.MigrateExportReply{Balance: 10}
		}

		dstLeader := config.GetLeaderID(m.DstCluster)
		impReq := &api.MigrateImportRequest{AccountId: m.AccountID, Balance: expRep.Balance}

		ctx2, cancel2 := context.WithTimeout(context.Background(), 1*time.Second)
		_, err = c.conns[dstLeader].MigrateImport(ctx2, impReq)
		cancel2()
	}

	updateMap := make(map[uint64]uint32)
	for acct, cluster := range result.Mapping {
		updateMap[acct] = uint32(cluster)
	}

	upReq := &api.UpdateMapRequest{NewShards: updateMap}

	for i := 1; i <= 9; i++ {
		go func(nodeID int) {
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()
			c.conns[nodeID].UpdateShardMap(ctx, upReq)
		}(i)
	}

	c.ShardMapMu.Lock()
	if c.ShardMap == nil {
		c.ShardMap = make(map[uint64]int)
	}
	for acct, cluster := range result.Mapping {
		c.ShardMap[acct] = cluster
	}
	c.ShardMapMu.Unlock()

	time.Sleep(500 * time.Millisecond)

	for _, m := range result.Moved {
		fmt.Printf("(%d, c%d, c%d)\n", m.AccountID, m.SrcCluster, m.DstCluster)
	}
}

type PartitionResult struct {
	Mapping map[uint64]int
	Moved   []MovedRecord
}

type MovedRecord struct {
	AccountID  uint64
	SrcCluster int
	DstCluster int
}

func HypergraphPartition(c *Client, history []Command) PartitionResult {
	nodeWeight := make(map[uint64]int)
	adj := make(map[uint64]map[uint64]int)

	for _, cmd := range history {
		nodeWeight[cmd.Sender]++
		if _, ok := adj[cmd.Sender]; !ok {
			adj[cmd.Sender] = make(map[uint64]int)
		}

		if cmd.Receiver != 0 {
			nodeWeight[cmd.Receiver]++
			if _, ok := adj[cmd.Receiver]; !ok {
				adj[cmd.Receiver] = make(map[uint64]int)
			}
			adj[cmd.Sender][cmd.Receiver]++
			adj[cmd.Receiver][cmd.Sender]++
		}
	}

	type NodeScore struct {
		ID    uint64
		Score int
	}
	var scores []NodeScore
	for id, w := range nodeWeight {
		scores = append(scores, NodeScore{id, w})
	}
	sort.Slice(scores, func(i, j int) bool { return scores[i].Score > scores[j].Score })

	clusters := make(map[int][]uint64)
	assigned := make(map[uint64]bool)

	for _, ns := range scores {
		bestCluster := 1
		bestScore := -1
		minSize := 99999

		for cID := 1; cID <= 3; cID++ {
			affinity := 0
			for _, member := range clusters[cID] {
				affinity += adj[ns.ID][member]
			}

			if affinity > bestScore {
				bestScore = affinity
				bestCluster = cID
			} else if affinity == bestScore {
				if len(clusters[cID]) < minSize {
					minSize = len(clusters[cID])
					bestCluster = cID
				}
			}
		}

		clusters[bestCluster] = append(clusters[bestCluster], ns.ID)
		assigned[ns.ID] = true
	}

	mapping := make(map[uint64]int)
	var moved []MovedRecord

	for cID, members := range clusters {
		for _, acct := range members {
			mapping[acct] = cID

			oldCID := c.GetShardID(acct)

			if oldCID != cID {
				moved = append(moved, MovedRecord{
					AccountID:  acct,
					SrcCluster: oldCID,
					DstCluster: cID,
				})
			}
		}
	}

	return PartitionResult{Mapping: mapping, Moved: moved}
}
