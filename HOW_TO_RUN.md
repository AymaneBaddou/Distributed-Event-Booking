# DEBS – How to Run

**Distributed Event Booking System** · Group 3 · CSM13001 Distributed Systems, Fall 2026
Mariam Bouja · Salma Elachqar · Aymane Baddou

This guide explains how to start the 3-node cluster (locally or on the course VMs), use it, and reproduce the five demo scenarios.

---

## 1. What you are running

- **3 server nodes**, each a separate Python process (`node.py`) with its own address. Every node talks to the other two over JSON/HTTP.
- Each event's seats are split into **blocks**; each block has one **owner** node (handles its bookings) and one **backup** node (receives a copy of every booking).
- A **coordinator** is elected with the **Bully algorithm**. All changes to the **ownership map** (create, split, merge, failover) go through **two-phase commit (2PC)**.
- A node that cannot see a **majority** (2 of 3) refuses writes with `503 NO_QUORUM` (no split brain).
- Optional: a **web dashboard** (`ui/`) and a **CLI client** (`client/cli.py`). Neither counts as a cluster node.

| Node | Host (course VMs) | Port |
| --- | --- | --- |
| 1 | `svm-11.cs.helsinki.fi` | 5001 |
| 2 | `svm-11-2.cs.helsinki.fi` | 5002 |
| 3 | `svm-11-3.cs.helsinki.fi` | 5003 |

---

## 2. Requirements

- Python 3.9 or newer
- Python packages: `flask`, `requests`

```bash
python3 -m pip install --user flask requests
```

If your Python refuses (`externally-managed-environment`), use a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install flask requests
```

---

## 3. Repository layout

| Path | What it is |
| --- | --- |
| `node.py` | Node entry point: `python3 node.py --id N`; also `/status` and `/admin/*` endpoints |
| `config.py` | Node addresses; `LOCAL=1` switches to `127.0.0.1:5001-5003` |
| `net.py`, `logger.py` | Node-to-node messaging (with simulated partitions) and event logging |
| `coordination/election.py` | Bully election, heartbeats, failure detection, quorum |
| `coordination/ownership.py` | Ownership map, two-phase commit, failover |
| `coordination/balancer.py` | Load-based split and merge (with hysteresis) |
| `data/store.py` | Seats and bookings, deduplication, disk snapshot |
| `data/api.py` | Client endpoints (`/book`, `/cancel`, `/events`, `/events/create`) |
| `data/replication.py`, `data/transfer.py` | Primary–backup replication; moving seat blocks between nodes |
| `data/test_data.py` | Automated test (22 checks) on 3 local nodes |
| `client/cli.py` | Command-line client |
| `ui/` | Web dashboard (`server.py` + `index.html`) |
| `scripts/` | `start_local.sh` (local cluster), `vm.sh` (course VMs) |
| `INTERFACES.md` | Contract between the modules: functions and HTTP messages |

---

## 4. Quick check: automated test (about 30 seconds)

From the repository root:

```bash
python3 data/test_data.py
```

It starts 3 local nodes, runs 22 checks (booking, conflicts, redirects, deduplication, replication, restart recovery, a 20-client race, block transfer) and stops them. Expected last line: `ALL TESTS PASSED`.

---

## 5. Run the cluster locally (one machine)

For trying the system out only; the graded setup is the VMs (section 6).

```bash
./scripts/start_local.sh                          # starts nodes 1, 2, 3 on ports 5001-5003
LOCAL=1 python3 client/cli.py status 1
LOCAL=1 python3 client/cli.py create E1 100
LOCAL=1 python3 client/cli.py book E1 7 alice     # 200 + bookingId (after a redirect to the owner)
LOCAL=1 python3 client/cli.py book E1 7 bob       # 409 SEAT_TAKEN
pkill -f node.py                                  # stop all nodes
```

Logs are in `logs/node1.log`, `logs/node2.log`, `logs/node3.log`.

To start from a clean state, delete the saved data first: `rm -f data/state_node*.json logs/*.log`.

---

## 6. Run the cluster on the course VMs

Each node runs on its own VM. The code is deployed to `~/debs` on each VM.

### Option A – with the deployment script (from your own machine)

`scripts/vm.sh` reaches the VMs over SSH. Your `~/.ssh/config` needs host entries `svm-11`, `svm-11-2`, `svm-11-3` (through the department's SSH gateway). Then:

```bash
bash scripts/vm.sh deploy        # copy the code to the 3 VMs
bash scripts/vm.sh restart       # start node 1, 2, 3
bash scripts/vm.sh check         # every node must show alive [1,2,3] and coordinator 3
```

Other commands: `crash N`, `start-node N`, `isolate N`, `heal N`.

### Option B – by hand, from inside svm-11

```bash
ssh svm-11
cd ~/debs
```

Clean start (stop, delete old data, start, check):

```bash
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/admin/crash
curl -s -X POST http://svm-11-2.cs.helsinki.fi:5002/admin/crash
curl -s -X POST http://svm-11-3.cs.helsinki.fi:5003/admin/crash

rm -f ~/debs/data/state_node*.json ~/debs/logs/*.log
ssh svm-11-2.cs.helsinki.fi 'rm -f ~/debs/data/state_node*.json ~/debs/logs/*.log'
ssh svm-11-3.cs.helsinki.fi 'rm -f ~/debs/data/state_node*.json ~/debs/logs/*.log'

nohup python3 node.py --id 1 > logs/stdout_node1.txt 2>&1 &
ssh svm-11-2.cs.helsinki.fi 'cd ~/debs && nohup python3 node.py --id 2 > logs/stdout_node2.txt 2>&1 &'
ssh svm-11-3.cs.helsinki.fi 'cd ~/debs && nohup python3 node.py --id 3 > logs/stdout_node3.txt 2>&1 &'

sleep 5
curl -s http://svm-11.cs.helsinki.fi:5001/status
curl -s http://svm-11-2.cs.helsinki.fi:5002/status
curl -s http://svm-11-3.cs.helsinki.fi:5003/status
```

Expected: all three show `"alive":[1,2,3]`, `"coordinator":3`, `"mapVersion":0`.

On the VMs, run the client **without** `LOCAL=1`: `python3 client/cli.py create E1 100`.

---

## 7. Web dashboard (optional)

Shows the three nodes (role, alive set, map version, load), the seat map coloured by owner, and buttons for each demo scenario (book, race, flash-sale load, crash, cut off).

**Locally:**

```bash
./scripts/start_local.sh
LOCAL=1 python3 ui/server.py
```

Open http://localhost:8093.

**On the VMs:** log in with a tunnel, then start the dashboard on svm-11:

```bash
ssh -L 8093:localhost:8093 svm-11
cd ~/debs
python3 ui/server.py
```

Open http://localhost:8093 on your own machine. If port 8093 is taken on the shared VM, use `UI_PORT=8094 python3 ui/server.py` and 8094 in both places.

The dashboard cannot restart a crashed node: use `bash scripts/vm.sh start-node N` or the `nohup` line from section 6.

---

## 8. The five demo scenarios

Run on the VMs from `~/debs` on svm-11, after a clean start (section 6). `J` is a shortcut for the JSON header:

```bash
J="Content-Type: application/json"
```

The commands below assume the owners shown in the comments. **Always check the owner first** with `/map`; if a node answers with `{"owner": N, ...}` (a redirect), send the same request to node N.

### Test 1 – Race for the last seat (consistency)

```bash
python3 client/cli.py create E1 100
for i in $(seq 1 10); do python3 client/cli.py book E1 5 user$i & done; wait
curl -s "http://svm-11-3.cs.helsinki.fi:5003/events?scope=cluster"
```

Expected: exactly one `200`, nine `409 SEAT_TAKEN`; the cluster view shows `"booked":1`.

### Test 2 – Split under load, then merge (scalability, 2PC)

```bash
python3 client/cli.py create E1 100
curl -s http://svm-11.cs.helsinki.fi:5001/map       # one block [1,100]
```

Then send about 40 bookings/s for 20 s (the dashboard's **Send load** button does this), and watch `/map` during and after:

```bash
curl -s http://svm-11.cs.helsinki.fi:5001/map
grep -E '"event": "(SPLIT|MERGE)"' logs/node1.log
```

Expected: during the load, E1 becomes two blocks with different owners (version 2); about 15–20 s after the load stops, it merges back into one block (version 3). Every node shows the same `mapVersion`.

### Test 3 – Owner crash (fault tolerance, replication)

```bash
python3 client/cli.py create E1 100
curl -s http://svm-11.cs.helsinki.fi:5001/map        # owner 1, backup 2
python3 client/cli.py book E1 20 carol
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/admin/crash
sleep 8
curl -s http://svm-11-2.cs.helsinki.fi:5002/map      # owner is now 2, version 2
curl -s -X POST http://svm-11-2.cs.helsinki.fi:5002/book -H "$J" -d '{"requestId":"t3a","eventId":"E1","seatId":20,"userId":"dave"}'
```

Expected: the backup is promoted to owner; Dave gets `SEAT_TAKEN` (Carol's booking survived). Restart node 1 with `nohup python3 node.py --id 1 > logs/stdout_node1.txt 2>&1 &`.

### Test 4 – Coordinator crash (consensus, re-election)

```bash
curl -s -X POST http://svm-11-3.cs.helsinki.fi:5003/events/create -H "$J" -d '{"requestId":"c4","eventId":"E1","name":"E1","totalSeats":100}'
curl -s -X POST http://svm-11-3.cs.helsinki.fi:5003/book -H "$J" -d '{"requestId":"t4a","eventId":"E1","seatId":10,"userId":"alice"}'
curl -s -X POST http://svm-11-3.cs.helsinki.fi:5003/admin/crash
sleep 8
curl -s http://svm-11.cs.helsinki.fi:5001/status     # coordinator 2, alive [1,2]
curl -s http://svm-11.cs.helsinki.fi:5001/map        # E1 has a new owner, version 2
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/book -H "$J" -d '{"requestId":"t4b","eventId":"E1","seatId":10,"userId":"bob"}'
grep -E '"event": "(NODE_DEAD|COORDINATOR_ELECTED|FAILOVER)"' logs/node1.log
```

Expected: node 2 becomes coordinator; E1 fails over; Bob gets `SEAT_TAKEN`.

### Test 5 – Network partition (no split brain)

```bash
python3 client/cli.py create E1 100                  # owner 1
python3 client/cli.py book E1 10 alice

# cut node 1 off in both directions
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/admin/partition -H "$J" -d '{"peerId":2,"blocked":true}'
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/admin/partition -H "$J" -d '{"peerId":3,"blocked":true}'
curl -s -X POST http://svm-11-2.cs.helsinki.fi:5002/admin/partition -H "$J" -d '{"peerId":1,"blocked":true}'
curl -s -X POST http://svm-11-3.cs.helsinki.fi:5003/admin/partition -H "$J" -d '{"peerId":1,"blocked":true}'
sleep 8

curl -s http://svm-11.cs.helsinki.fi:5001/status     # alive [1], coordinator null
curl -s http://svm-11-2.cs.helsinki.fi:5002/map      # E1 now owned by node 2
curl -s -X POST http://svm-11.cs.helsinki.fi:5001/book -H "$J" -d '{"requestId":"t5a","eventId":"E1","seatId":12,"userId":"eve"}'
curl -s -X POST http://svm-11-2.cs.helsinki.fi:5002/book -H "$J" -d '{"requestId":"t5b","eventId":"E1","seatId":12,"userId":"frank"}'
```

Expected: Eve, on the isolated node, gets `NO_QUORUM`; Frank, on the majority side, gets a `bookingId`, so seat 12 is sold exactly once. To heal, send the same four partition commands with `"blocked":false`; after about 8 s all nodes are alive again with the same `mapVersion`.

---

## 9. HTTP endpoints (summary)

| Endpoint | Purpose |
| --- | --- |
| `GET /status` | Node id, alive set, coordinator, map version, load, network state |
| `GET /map` | Ownership map: blocks with owner and backup, and the map version |
| `POST /events/create` | `{requestId, eventId, name, totalSeats}` |
| `POST /book` | `{requestId, eventId, seatId, userId}` → `200`, `409 SEAT_TAKEN`, `307` (redirect to owner), `503 BLOCK_FROZEN` or `503 NO_QUORUM` |
| `POST /cancel` | `{requestId, bookingId}` |
| `GET /events?scope=cluster` | Seat state read from each seat's current owner |
| `POST /admin/crash` | Stop this node's process |
| `POST /admin/partition` | `{peerId, blocked}`: simulate a cut link to a peer |

The full contract, including the node-to-node messages (election, 2PC, replication, transfer), is in `INTERFACES.md`.

---

## 10. Troubleshooting

| Problem | Fix |
| --- | --- |
| `Address already in use` | Old nodes still running: `pkill -f node.py` (on the VMs, `pkill -u $USER -f node.py`) |
| A node keeps old bookings after restart | Delete `data/state_node*.json` before starting (clean start) |
| `ModuleNotFoundError: flask` / `requests` | `python3 -m pip install --user flask requests`, or use a virtual environment |
| A booking answers `{"owner": N, ...}` | Redirect: the seat is owned by node N; send the request there (`cli.py` does this automatically) |
| `NO_QUORUM` when nothing was cut off | A node was started more than a few seconds after the others; wait about 5 s and retry |
| `ssh` asks for a password at each command | Normal on the department VMs; enter it, or set up SSH keys between the VMs |
