#!/bin/bash
# Start 3 nodes on this Mac (ports 5001-5003). Stop with: pkill -f node.py
cd "$(dirname "$0")/.."
mkdir -p logs
for i in 1 2 3; do
  LOCAL=1 python3 node.py --id $i > logs/stdout_node$i.txt 2>&1 &
done
sleep 1
echo "Nodes started. Try: LOCAL=1 python3 client/cli.py status 1"
