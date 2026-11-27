# DEBS – Distributed Event Booking System (Group 3)

Mariam Bouja · Salma Elachqar · Aymane Baddou — CSM13001 Distributed Systems, Fall 2026

See **INTERFACES.md** for the contract between modules.

## Run locally (Mac)
```bash
python3 -m pip install --user flask requests
./scripts/start_local.sh
LOCAL=1 python3 client/cli.py create E1 100
LOCAL=1 python3 client/cli.py book E1 7 alice     # starts at node 2 -> redirected to owner
LOCAL=1 python3 client/cli.py book E1 7 bob       # 409 SEAT_TAKEN
LOCAL=1 python3 client/cli.py status 1
pkill -f node.py
```

## Run on the course VMs
On each VM (svm-11 → id 1, svm-11-2 → id 2, svm-11-3 → id 3):
```bash
python3 -m pip install --user flask requests
python3 node.py --id <id>
```

## Layout
| Folder / file | Owner | What |
|---|---|---|
| `coordination/` | Aymane | Bully election, ownership map, 2PC, split/merge |
| `data/` | Mariam | seat state, booking API, replication, block transfer |
| `node.py config.py net.py logger.py client/ scripts/` | Salma | infra, logging, admin, client, tests |
