package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"banking/api"
	"banking/pkg/config"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	TotalAccounts = 9000
)

var (
	totalOps     atomic.Uint64
	totalSuccess atomic.Uint64
	totalFail    atomic.Uint64
	totalLatency atomic.Int64

	globalTxnCounter atomic.Uint64

	conns = make(map[int]api.NodeClient)

	shardLeaders = make(map[int]int)
	leaderMu     sync.RWMutex
)

func main() {
	clients := flag.Int("c", 10, "Number of concurrent clients")
	numTxns := flag.Int("n", 1000, "Total number of transactions to execute")

	rwRatio := flag.Float64("rw", 0.85, "Percentage of Read-Write transactions (0.0 - 1.0). Default 0.85")
	crossRatio := flag.Float64("cross", 0.1, "Percentage of Cross-Shard txns (for Transfer/Amalgamate)")
	skew := flag.Float64("skew", 0.0, "Zipf skew parameter (0 = Uniform, > 1.0 = Skewed)")

	flag.Parse()

	log.Printf("--- Starting SmallBank Benchmark ---")
	log.Printf("Clients: %d", *clients)
	log.Printf("Total Transactions: %d", *numTxns)
	log.Printf("Workload: %.0f%% Reads (Balance), %.0f%% Writes (SmallBank Mix)", (1.0-*rwRatio)*100, *rwRatio*100)
	log.Printf("Cross-Shard Ratio (where applicable): %.0f%%", *crossRatio*100)
	log.Printf("Distribution Skew: %.2f", *skew)

	initConnections()
	resetAllNodes()

	var wg sync.WaitGroup

	var zipf *rand.Zipf
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	if *skew > 1.0 {
		zipf = rand.NewZipf(r, *skew, 1.0, uint64(TotalAccounts-1))
	}

	start := time.Now()

	for i := 0; i < *clients; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			workerLoop(workerID, uint64(*numTxns), *rwRatio, *crossRatio, zipf)
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	ops := totalOps.Load()
	succ := totalSuccess.Load()
	fail := totalFail.Load()
	latTotal := totalLatency.Load()

	tps := 0.0
	if elapsed.Seconds() > 0 {
		tps = float64(succ) / elapsed.Seconds()
	}

	avgLat := float64(0)
	if succ > 0 {
		avgLat = float64(latTotal) / float64(succ) / 1000.0
	}

	fmt.Println("\n--- Benchmark Results ---")
	fmt.Printf("Total Requests:   %d\n", ops)
	fmt.Printf("Successful:       %d\n", succ)
	fmt.Printf("Failed:           %d\n", fail)
	fmt.Printf("Time Elapsed:     %.4f s\n", elapsed.Seconds())
	fmt.Printf("Throughput:       %.2f txn/sec\n", tps)
	fmt.Printf("Avg Latency:      %.2f ms\n", avgLat)
	fmt.Println("-------------------------")
}

func initConnections() {
	leaderMu.Lock()
	defer leaderMu.Unlock()

	for i := 1; i <= 9; i++ {
		addr := config.GetNodeAddress(i)
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed to connect to n%d: %v", i, err)
		}
		conns[i] = api.NewNodeClient(conn)
	}

	shardLeaders[1] = config.GetLeaderID(1)
	shardLeaders[2] = config.GetLeaderID(2)
	shardLeaders[3] = config.GetLeaderID(3)
}

func resetAllNodes() {
	log.Println("Resetting all nodes...")
	var wg sync.WaitGroup
	for i := 1; i <= 9; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			conns[id].Reset(ctx, &api.ResetRequest{})
		}(i)
	}
	wg.Wait()
	time.Sleep(1 * time.Second)
}

func workerLoop(id int, maxTxns uint64, rwRatio, crossRatio float64, zipf *rand.Zipf) {
	localRand := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))

	for {
		val := globalTxnCounter.Add(1)
		if val > maxTxns {
			return
		}

		cust1 := pickAccount(localRand, zipf)
		shard1 := config.GetShardID(cust1)

		req := &api.ClientRequest{
			Txn: &api.Transaction{
				Id:     fmt.Sprintf("w%d-%d", id, time.Now().UnixNano()),
				Sender: cust1,
				Amount: uint64(localRand.Intn(100) + 1),
			},
		}

		isWrite := localRand.Float64() < rwRatio

		if !isWrite {
			req.Type = api.TxnType_BALANCE
			req.Txn.Receiver = 0
		} else {
			wDice := localRand.Intn(85)

			if wDice < 15 {
				req.Type = api.TxnType_AMALGAMATE
				isCross := localRand.Float64() < crossRatio
				cust2 := pickReceiver(localRand, cust1, shard1, isCross)
				req.Txn.Receiver = cust2
			} else if wDice < 30 {
				req.Type = api.TxnType_DEPOSIT_CHECKING
				req.Txn.Receiver = 0
			} else if wDice < 45 {
				req.Type = api.TxnType_TRANSACT_SAVINGS
				req.Txn.Receiver = 0
			} else if wDice < 60 {
				req.Type = api.TxnType_WRITE_CHECK
				req.Txn.Receiver = 0
			} else {
				req.Type = api.TxnType_TRANSFER
				isCross := localRand.Float64() < crossRatio
				cust2 := pickReceiver(localRand, cust1, shard1, isCross)
				req.Txn.Receiver = cust2
			}
		}

		t0 := time.Now()
		success := submitRequestSmart(shard1, req)
		dur := time.Since(t0)

		totalOps.Add(1)
		if success {
			totalSuccess.Add(1)
			totalLatency.Add(dur.Microseconds())
		} else {
			totalFail.Add(1)
		}
	}
}

func pickAccount(r *rand.Rand, zipf *rand.Zipf) uint64 {
	if zipf != nil {
		v := zipf.Uint64()
		return (v % TotalAccounts) + 1
	}
	return uint64(r.Intn(TotalAccounts) + 1)
}

func pickReceiver(r *rand.Rand, sender uint64, senderShard int, crossShard bool) uint64 {
	for {
		cand := uint64(r.Intn(TotalAccounts) + 1)
		if cand == sender {
			continue
		}
		candShard := config.GetShardID(cand)

		if crossShard {
			if candShard != senderShard {
				return cand
			}
		} else {
			if candShard == senderShard {
				return cand
			}
		}
	}
}

func submitRequestSmart(shardID int, req *api.ClientRequest) bool {
	leaderMu.RLock()
	leaderID := shardLeaders[shardID]
	leaderMu.RUnlock()

	client, ok := conns[leaderID]
	if !ok {
		return false
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	resp, err := client.SubmitTransaction(ctx, req)
	if err != nil {
		return false
	}

	if resp.Success {
		return true
	}

	if strings.Contains(resp.Message, "Not Leader") {
		var newLeaderID int
		_, scanErr := fmt.Sscanf(resp.Message, "Not Leader. Try n%d", &newLeaderID)

		if scanErr == nil && newLeaderID != 0 {
			leaderMu.Lock()
			shardLeaders[shardID] = newLeaderID
			leaderMu.Unlock()

			client = conns[newLeaderID]
			ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel2()

			resp2, err2 := client.SubmitTransaction(ctx2, req)
			if err2 == nil && resp2.Success {
				return true
			}
		}
	}

	return false
}
