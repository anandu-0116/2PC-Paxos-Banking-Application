#!/bin/bash

# 1. Create a logs directory
mkdir -p logs

# 2. Kill any existing nodes (cleanup)
echo "Killing old processes..."
pkill -f "cmd/server/main.go"

# 3. Build the binary (faster than 'go run' 9 times)
echo "Building server..."
go build -o bin/server cmd/server/main.go

# 4. Launch 9 Nodes
echo "Starting 9 nodes..."

# Cluster 1 (Nodes 1-3)
./bin/server -id=1 > logs/node_1.log 2>&1 &
./bin/server -id=2 > logs/node_2.log 2>&1 &
./bin/server -id=3 > logs/node_3.log 2>&1 &

# Cluster 2 (Nodes 4-6)
./bin/server -id=4 > logs/node_4.log 2>&1 &
./bin/server -id=5 > logs/node_5.log 2>&1 &
./bin/server -id=6 > logs/node_6.log 2>&1 &

# Cluster 3 (Nodes 7-9)
./bin/server -id=7 > logs/node_7.log 2>&1 &
./bin/server -id=8 > logs/node_8.log 2>&1 &
./bin/server -id=9 > logs/node_9.log 2>&1 &

echo "All nodes started! Logs are in ./logs/"
echo "To follow Node 1's logs, run: tail -f logs/node_1.log"
echo "To stop everything, run: pkill -f bin/server"