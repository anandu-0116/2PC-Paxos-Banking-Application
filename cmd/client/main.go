package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"banking/api"
	"banking/pkg/config"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

var (
	reTransfer = regexp.MustCompile(`\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*\)`)
	reBalance  = regexp.MustCompile(`\(\s*(\d+)\s*\)`)
	reFail     = regexp.MustCompile(`F\(n(\d+)\)`)
	reRecover  = regexp.MustCompile(`R\(n(\d+)\)`)
	rePrintBal = regexp.MustCompile(`PrintBalance\(\s*(\d+)\s*\)`)
)

type Client struct {
	conns       map[int]api.NodeClient
	leaderHints map[int]int
	mu          sync.RWMutex

	LastSetHistory []Command

	ShardMap   map[uint64]int
	ShardMapMu sync.RWMutex

	LastSetMetrics PerformanceMetrics
}

type PerformanceMetrics struct {
	Throughput float64
	AvgLatency float64
	HasRun     bool
}

func main() {
	inputFile := flag.String("input", "tests.csv", "Input CSV file path")
	flag.Parse()

	client := &Client{
		conns:       make(map[int]api.NodeClient),
		leaderHints: make(map[int]int),
	}
	client.connectAll()

	sets := parseCSV(*inputFile)
	reader := bufio.NewReader(os.Stdin)

	for _, set := range sets {
		fmt.Printf("\n=== Press Enter to run Set %s (Live: %s) ===\n", set.ID, set.LiveNodes)
		reader.ReadString('\n')

		client.flushSystem()

		aliveMap := parseLiveNodes(set.LiveNodes)

		var failWg sync.WaitGroup
		for i := 1; i <= 9; i++ {
			if !aliveMap[i] {
				failWg.Add(1)
				go func(id int) {
					defer failWg.Done()
					ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
					defer cancel()
					fmt.Printf("Enforcing initial failure of n%d\n", id)
					client.conns[id].SimulateFailure(ctx, &api.FailRequest{})
				}(i)
			}
		}
		failWg.Wait()

		start := time.Now()
		committed, latencies := client.processSet(set)
		duration := time.Since(start).Seconds()

		if committed > 0 {
			avgLat := 0.0
			for _, l := range latencies {
				avgLat += l
			}
			avgLat = avgLat / float64(len(latencies))
			fmt.Printf("Set %s Results:\n", set.ID)
			fmt.Printf("  Throughput: %.2f tx/sec\n", float64(committed)/duration)
			fmt.Printf("  Avg Latency: %.4f sec\n", avgLat)
		} else {
			fmt.Println("No transactions executed.")
		}

		interactiveMode(client, reader)
	}
}

func (c *Client) connectAll() {
	for i := 1; i <= 9; i++ {
		conn, err := grpc.NewClient(config.GetNodeAddress(i), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed to dial n%d: %v", i, err)
		}
		c.conns[i] = api.NewNodeClient(conn)
	}
}

func clusterNodes(shardID int) []int {
	start := (shardID-1)*config.NodesPerCluster + 1
	end := shardID * config.NodesPerCluster
	nodes := make([]int, 0, config.NodesPerCluster)
	for id := start; id <= end; id++ {
		nodes = append(nodes, id)
	}
	return nodes
}

func (c *Client) SubmitWithLeaderHints(ctx context.Context, shardID int, req *api.ClientRequest) (*api.ClientReply, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("timeout: failed to find leader for shard %d", shardID)
		case <-ticker.C:
			c.mu.RLock()
			target := c.leaderHints[shardID]
			c.mu.RUnlock()
			if target == 0 {
				target = config.GetLeaderID(shardID)
			}

			reply, success := c.tryNode(ctx, target, req, shardID)
			if success {
				return reply, nil
			}

			nodes := clusterNodes(shardID)
			for _, nodeID := range nodes {
				if nodeID == target {
					continue
				}
				reply, success := c.tryNode(ctx, nodeID, req, shardID)
				if success {
					return reply, nil
				}
			}
		}
	}
}

func (c *Client) tryNode(ctx context.Context, nodeID int, req *api.ClientRequest, shardID int) (*api.ClientReply, bool) {
	resp, err := c.conns[nodeID].SubmitTransaction(ctx, req)

	if err != nil {
		return nil, false
	}

	if resp.Success {
		c.mu.Lock()
		c.leaderHints[shardID] = nodeID
		c.mu.Unlock()
		return resp, true
	}

	if strings.HasPrefix(resp.Message, "Not Leader") {
		var hintID int
		_, scanErr := fmt.Sscanf(resp.Message, "Not Leader. Try n%d", &hintID)
		if scanErr == nil && hintID != 0 {
			c.mu.Lock()
			c.leaderHints[shardID] = hintID
			c.mu.Unlock()
		}
	}

	return nil, false
}

func (c *Client) flushSystem() {
	fmt.Println("Flushing system state...")
	var wg sync.WaitGroup
	for i := 1; i <= 9; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()
			c.conns[id].Reset(ctx, &api.ResetRequest{})
		}(i)
	}
	wg.Wait()
}

func (c *Client) processSet(set TestSet) (int, []float64) {
	c.LastSetHistory = make([]Command, 0)

	startSetTime := time.Now()

	var latencies []float64
	var mu sync.Mutex
	var wg sync.WaitGroup

	committedCount := 0

	for _, cmd := range set.Commands {
		if cmd.IsTxn {
			c.LastSetHistory = append(c.LastSetHistory, cmd)
			wg.Add(1)
			go func(t Command) {
				defer wg.Done()
				start := time.Now()

				shardID := c.GetShardID(t.Sender)

				req := &api.ClientRequest{
					Txn: &api.Transaction{
						Sender:   t.Sender,
						Receiver: t.Receiver,
						Amount:   t.Amount,
						Id:       fmt.Sprintf("req-%d-%d", time.Now().UnixNano(), rand.Intn(100000)),
					},
				}

				if t.IsBalance {
					req.Type = api.TxnType_BALANCE
				} else {
					req.Type = api.TxnType_TRANSFER
				}

				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()

				resp, err := c.SubmitWithLeaderHints(ctx, shardID, req)

				dur := time.Since(start).Seconds()

				mu.Lock()
				if err == nil && resp.Success {
					latencies = append(latencies, dur)
					committedCount++

					if t.IsBalance {
						fmt.Printf("[CL] Balance query (%d) -> %d\n", t.Sender, resp.Balance)
					}
				}
				mu.Unlock()
			}(cmd)
		} else {
			wg.Wait()

			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			if cmd.IsFail {
				fmt.Printf("Executing F(n%d)\n", cmd.NodeID)
				c.conns[cmd.NodeID].SimulateFailure(ctx, &api.FailRequest{})
			} else {
				fmt.Printf("Executing R(n%d)\n", cmd.NodeID)
				c.conns[cmd.NodeID].SimulateRecovery(ctx, &api.RecoverRequest{})
			}
			cancel()
		}
	}

	wg.Wait()
	totalDuration := time.Since(startSetTime).Seconds()

	avgLat := 0.0
	if len(latencies) > 0 {
		sum := 0.0
		for _, l := range latencies {
			sum += l
		}
		avgLat = sum / float64(len(latencies))
	}

	tps := 0.0
	if totalDuration > 0 {
		tps = float64(committedCount) / totalDuration
	}

	c.mu.Lock()
	c.LastSetMetrics = PerformanceMetrics{
		Throughput: tps,
		AvgLatency: avgLat,
		HasRun:     true,
	}
	c.mu.Unlock()

	return committedCount, latencies
}

// CSV Parsing Helpers

type Command struct {
	IsTxn     bool
	IsBalance bool
	Sender    uint64
	Receiver  uint64
	Amount    uint64
	IsFail    bool
	NodeID    int
}

type TestSet struct {
	ID        string
	LiveNodes string
	Commands  []Command
}

func parseCSV(path string) []TestSet {
	file, err := os.Open(path)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	r := csv.NewReader(file)
	records, err := r.ReadAll()
	if err != nil {
		log.Fatal(err)
	}

	var sets []TestSet
	var currentSet *TestSet

	for i, row := range records {
		if i == 0 {
			continue
		} // Header

		// New Set Detection
		if row[0] != "" {
			if currentSet != nil {
				sets = append(sets, *currentSet)
			}
			currentSet = &TestSet{
				ID:        row[0],
				LiveNodes: row[2],
			}
		}

		// Parse Command
		cmdStr := strings.TrimSpace(row[1])
		if cmdStr == "" {
			continue
		}

		cmd := Command{}

		if match := reTransfer.FindStringSubmatch(cmdStr); match != nil {
			cmd.IsTxn = true
			cmd.Sender, _ = strconv.ParseUint(match[1], 10, 64)
			cmd.Receiver, _ = strconv.ParseUint(match[2], 10, 64)
			cmd.Amount, _ = strconv.ParseUint(match[3], 10, 64)
		} else if match := reBalance.FindStringSubmatch(cmdStr); match != nil {
			cmd.IsTxn = true
			cmd.IsBalance = true
			cmd.Sender, _ = strconv.ParseUint(match[1], 10, 64)
		} else if match := reFail.FindStringSubmatch(cmdStr); match != nil {
			cmd.IsFail = true
			cmd.NodeID, _ = strconv.Atoi(match[1])
		} else if match := reRecover.FindStringSubmatch(cmdStr); match != nil {
			cmd.IsFail = false // Recovery
			cmd.NodeID, _ = strconv.Atoi(match[1])
		} else {
			log.Printf("Skipping unknown command: %s", cmdStr)
			continue
		}

		currentSet.Commands = append(currentSet.Commands, cmd)
	}
	if currentSet != nil {
		sets = append(sets, *currentSet)
	}
	return sets
}

func interactiveMode(c *Client, reader *bufio.Reader) {
	fmt.Println("Interactive Mode: Type 'PrintBalance(id)', 'PrintDB', 'PrintReshard', 'PrintView', 'Performance', 'next', or 'quit'")
	for {
		fmt.Print("> ")
		text, _ := reader.ReadString('\n')
		text = strings.TrimSpace(text)

		if text == "next" {
			return
		}
		if text == "quit" {
			os.Exit(0)
		}

		if text == "PrintView" {
			runPrintView(c)
		} else if text == "Performance" {
			runPerformance(c)
		} else if text == "PrintDB" {
			runPrintDB(c)
		} else if text == "PrintReshard" {
			runPrintReshard(c)
		} else if match := rePrintBal.FindStringSubmatch(text); match != nil {
			id, _ := strconv.ParseUint(match[1], 10, 64)
			runPrintBalance(c, id)
		} else {
			fmt.Println("Unknown command.")
		}
	}
}

func runPrintBalance(c *Client, accountID uint64) {
	clusterID := c.GetShardID(accountID)
	startNode := (clusterID-1)*3 + 1
	endNode := clusterID * 3

	var results []string
	var mu sync.Mutex
	var wg sync.WaitGroup

	// 3. Query in Parallel
	for i := startNode; i <= endNode; i++ {
		wg.Add(1)
		go func(nodeID int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()

			resp, err := c.conns[nodeID].GetBalance(ctx, &api.GetBalanceRequest{AccountId: accountID})

			val := uint64(0)
			if err != nil {
				mu.Lock()
				results = append(results, fmt.Sprintf("n%d : ERR", nodeID))
				mu.Unlock()
				return
			}
			val = resp.Balance

			mu.Lock()
			results = append(results, fmt.Sprintf("n%d : %d", nodeID, val))
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	sort.Slice(results, func(i, j int) bool {
		return results[i] < results[j]
	})

	fmt.Println(strings.Join(results, ", "))
}

func runPrintDB(c *Client) {
	var wg sync.WaitGroup
	results := make([]string, 10)

	for i := 1; i <= 9; i++ {
		wg.Add(1)
		go func(nodeID int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			resp, err := c.conns[nodeID].PrintDB(ctx, &emptypb.Empty{})
			if err != nil {
				return
			}

			if len(resp.Balances) == 0 {
				return
			}

			var keys []string
			for k := range resp.Balances {
				keys = append(keys, k)
			}
			sort.Strings(keys)

			var parts []string
			for _, k := range keys {
				parts = append(parts, fmt.Sprintf("%s: %d", k, resp.Balances[k]))
			}
			results[nodeID] = fmt.Sprintf("n%d : %s", nodeID, strings.Join(parts, ", "))
		}(i)
	}
	wg.Wait()

	for i := 1; i <= 9; i++ {
		if results[i] != "" {
			fmt.Println(results[i])
		}
	}
}

func parseLiveNodes(liveStr string) map[int]bool {
	alive := make(map[int]bool)
	re := regexp.MustCompile(`n(\d+)`)
	matches := re.FindAllStringSubmatch(liveStr, -1)

	for _, match := range matches {
		if len(match) == 2 {
			id, _ := strconv.Atoi(match[1])
			alive[id] = true
		}
	}
	return alive
}

func (c *Client) GetShardID(accountID uint64) int {
	c.ShardMapMu.RLock()
	defer c.ShardMapMu.RUnlock()

	if c.ShardMap != nil {
		if cluster, ok := c.ShardMap[accountID]; ok {
			return cluster
		}
	}

	return config.GetShardID(accountID)
}

func runPerformance(c *Client) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.LastSetMetrics.HasRun {
		fmt.Println("No test set has been executed yet.")
		return
	}

	fmt.Printf("Throughput: %.2f tx/sec\n", c.LastSetMetrics.Throughput)
	fmt.Printf("Avg Latency: %.4f sec\n", c.LastSetMetrics.AvgLatency)
}

func runPrintView(c *Client) {
	var wg sync.WaitGroup
	allEvents := make([]*api.ViewEvent, 0)
	var mu sync.Mutex

	for i := 1; i <= 9; i++ {
		wg.Add(1)
		go func(nodeID int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			resp, err := c.conns[nodeID].GetViewHistory(ctx, &api.GetViewHistoryRequest{})
			if err == nil && len(resp.Events) > 0 {
				mu.Lock()
				allEvents = append(allEvents, resp.Events...)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	if len(allEvents) == 0 {
		fmt.Println("No view changes recorded.")
		return
	}

	sort.Slice(allEvents, func(i, j int) bool {
		if allEvents[i].Ballot.N != allEvents[j].Ballot.N {
			return allEvents[i].Ballot.N < allEvents[j].Ballot.N
		}
		return allEvents[i].Ballot.NodeId < allEvents[j].Ballot.NodeId
	})

	for _, e := range allEvents {
		fmt.Printf("<NEW-VIEW, (%d, %d), AcceptLog>\n", e.Ballot.N, e.Ballot.NodeId)

		fmt.Printf("AcceptLog: {")
		for i, entry := range e.LogSummary {
			fmt.Print(entry)
			if i < len(e.LogSummary)-1 {
				fmt.Print(", ")
			}
		}
		fmt.Printf("}\n\n")
	}
}
