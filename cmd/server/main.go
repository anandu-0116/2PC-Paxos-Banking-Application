package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"banking/api"
	"banking/pkg/config"
	"banking/pkg/node"

	"google.golang.org/grpc"
)

func main() {
	nodeID := flag.Int("id", 0, "Node ID (1-9)")
	flag.Parse()

	if *nodeID < 1 || *nodeID > 9 {
		log.Fatalf("Invalid Node ID: %d. Must be 1-9.", *nodeID)
	}

	addr := config.GetNodeAddress(*nodeID)
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Failed to listen on %s: %v", addr, err)
	}

	serverNode := node.NewNode(*nodeID)

	grpcServer := grpc.NewServer()
	api.RegisterNodeServer(grpcServer, serverNode)

	log.Printf("--- Node %d (Cluster %d) started on %s ---",
		*nodeID, config.GetClusterID(*nodeID), addr)

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		log.Printf("\nShutting down Node %d...", *nodeID)
		grpcServer.GracefulStop()
		os.Exit(0)
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
