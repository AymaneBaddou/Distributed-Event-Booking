#!/bin/bash
# Manage the 3 DEBS nodes on the course VMs (owner: Salma).
#
# Usage:  bash scripts/vm.sh deploy | start | stop | restart | check | logs
#   deploy  - copy the code to all 3 VMs (into ~/debs)
#   start   - start node 1 on svm-11, node 2 on svm-11-2, node 3 on svm-11-3
#   stop    - stop the node on every VM
#   restart - stop + start
#   check   - from EVERY VM, call /status on ALL 3 nodes (proves each node reaches the 2 others)
#   logs    - copy the node logs from the VMs to logs/vms/ on this Mac
#
# Needs ~/.ssh/config entries svm-11, svm-11-2, svm-11-3 (with ProxyJump melkki off-campus)
# and the SSH key installed with ssh-copy-id, so no passwords are asked.

set -e
cd "$(dirname "$0")/.."

HOSTS=(svm-11 svm-11-2 svm-11-3)   # node 1, node 2, node 3
REMOTE_DIR="debs"                  # folder in the home directory on each VM

host_of() { echo "${HOSTS[$(( $1 - 1 ))]}"; }

deploy() {
  for i in 1 2 3; do
    h=$(host_of "$i")
    echo "== Copying code to $h (node $i)"
    rsync -az \
      --exclude '.git' --exclude '.venv' --exclude '__pycache__' \
      --exclude 'logs/' --exclude 'data/state_node*.json' \
      ./ "$h:$REMOTE_DIR/"
  done
  echo "Deploy done."
}

start() {
  for i in 1 2 3; do
    h=$(host_of "$i")
    echo "== Starting node $i on $h"
    # nohup + redirects let the node keep running after ssh disconnects
    ssh "$h" "cd $REMOTE_DIR && mkdir -p logs && (nohup python3 node.py --id $i > logs/stdout_node$i.txt 2>&1 < /dev/null &)"
  done
  echo "Waiting for nodes to come up..."
  sleep 3
  check
}

stop() {
  for i in 1 2 3; do
    h=$(host_of "$i")
    echo "== Stopping node $i on $h"
    # [n] stops pkill from matching (and killing) its own ssh shell
    ssh "$h" "pkill -f '[n]ode.py --id'" || true
  done
}

check() {
  for i in 1 2 3; do
    h=$(host_of "$i")
    echo "== From $h (node $i):"
    ssh "$h" python3 - <<'EOF'
import urllib.request
nodes = {1: "svm-11", 2: "svm-11-2", 3: "svm-11-3"}
for n, name in nodes.items():
    url = f"http://{name}.cs.helsinki.fi:{5000 + n}/status"
    try:
        reply = urllib.request.urlopen(url, timeout=3).read().decode().strip()
        print(f"  node {n}: OK  {reply}")
    except Exception as e:
        print(f"  node {n}: FAILED ({e})")
EOF
  done
}

logs() {
  mkdir -p logs/vms
  for i in 1 2 3; do
    h=$(host_of "$i")
    echo "== Fetching logs from $h"
    scp -q "$h:$REMOTE_DIR/logs/node$i.log" "$h:$REMOTE_DIR/logs/stdout_node$i.txt" logs/vms/ || true
  done
  echo "Logs saved in logs/vms/"
}

case "$1" in
  deploy)  deploy ;;
  start)   start ;;
  stop)    stop ;;
  restart) stop; sleep 1; start ;;
  check)   check ;;
  logs)    logs ;;
  *) echo "Usage: bash scripts/vm.sh deploy|start|stop|restart|check|logs"; exit 1 ;;
esac
