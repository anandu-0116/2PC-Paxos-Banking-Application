package config

import "fmt"

const (
	NumClusters     = 3
	NodesPerCluster = 3
	TotalNodes      = 9
)

// returns the cluster ID for a given node ID
func GetClusterID(nodeID int) int {
	if nodeID >= 1 && nodeID <= 3 {
		return 1
	}
	if nodeID >= 4 && nodeID <= 6 {
		return 2
	}
	if nodeID >= 7 && nodeID <= 9 {
		return 3
	}
	return 0
}

// returns all node IDs in the same cluster
func GetPeers(nodeID int) []int {
	clusterID := GetClusterID(nodeID)
	start := (clusterID-1)*NodesPerCluster + 1

	peers := make([]int, 0)
	for i := 0; i < NodesPerCluster; i++ {
		peer := start + i
		if peer != nodeID {
			peers = append(peers, peer)
		}
	}
	return peers
}

// returns the default leader for a cluster
func GetLeaderID(clusterID int) int {
	switch clusterID {
	case 1:
		return 1
	case 2:
		return 4
	case 3:
		return 7
	default:
		return 1
	}
}

// to map a node ID (1-9000) to a Cluster ID (1-3)
// C1 [1...3000], C2 [3001...6000], C3 [6001...9000]
func GetShardID(dataID uint64) int {
	if dataID >= 1 && dataID <= 3000 {
		return 1
	}
	if dataID >= 3001 && dataID <= 6000 {
		return 2
	}
	if dataID >= 6001 && dataID <= 9000 {
		return 3
	}
	return 1
}

func GetNodeAddress(nodeID int) string {
	return fmt.Sprintf("127.0.0.1:%d", 50000+nodeID)
}
