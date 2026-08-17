# Distributed Concurrent Inventory Synchroniser

An autonomous synchronisation agent that detects, isolates, and resolves race conditions across three independent warehouse systems operating asynchronously and with network latency.

---

## Overview

In a distributed fulfillment network, warehouses process customer checkouts locally without continuous cross-node locking. When concurrent sales occur across different locations, standard systems risk double-selling stock.

This project implements a multi-step synchronisation agent that:
1. **Sensors / Queries:** Ingests uncommitted order transactions from distributed warehouse nodes concurrently.
2. **Detects Conflicts:** Validates batches against an authoritative append-only ledger, using deterministic timestamp sequencing to catch over-allocations.
3. **Resolves & Recovers:** Rejects invalid orders, executes automated rollbacks on affected warehouse nodes, and restores local invariant integrity.
4. **Rebalances Buffer Stock:** Dynamically redistributes remaining physical stock across locations to prevent localised inventory starvation.

---

## Architecture & Data Flow

                                  +-----------------------+
                                  |   Authoritative       |
                                  |   Central Ledger      |
                                  | (Append-Only Events)  |
                                  +-----------+-----------+
                                              ^
                                              | Validates & Commits
                                              v
    +-----------------------------------------------------------------------------------+
    |                            InventorySynchroniserAgent                             |
    |                                                                                   |
    |  1. Observe: Poll / ingest asynchronous event streams with random jitter          |
    |  2. Orient:  Compare uncommitted local transactions against Authoritative Ledger  |
    |  3. Decide:  Identify over-allocation, award stock by timestamp, mark conflicts   |
    |  4. Act:     Execute rollbacks/voids on losing nodes, rebalance buffer stock      |
    +-------------------+--------------------+-------------------+----------------------+
                    ^                    ^                   ^
                    | Read / Patch       | Read / Patch      | Read / Patch
                    v                    v                   v
            +---------------+    +---------------+   +---------------+
            |  Warehouse 1  |    |  Warehouse 2  |   |  Warehouse 3  |
            |  (London)     |    |  (Manchester) |   |  (Birmingham) |
            +---------------+    +---------------+   +---------------+

---

## Project Structure

```text
distributed-inventory-synchroniser/
├── synchroniser.py       # Core agent, mock warehouse APIs, ledger, and simulation suite
├── README.md             # Project documentation and execution instructions
├── requirements.txt      # Dependency specification
└── .gitignore            # Git exclusion rules
```

---

## Prerequisites & Installation
- Python 3.10+ (pure Python standard library, uses asyncio, dataclasses, logging, and enum).

---

## Quick Start

1. Clone the Repo
```
git clone https://github.com/<your-username>/distributed-inventory-synchroniser.git
cd distributed-inventory-synchroniser
```

2. (Optional) Create and activate a local virtual environment:
```
python3 -m venv .venv
source .venv/bin/activate   # On Windows: .venv\Scripts\activate
```

3. Run the demonstration suite:
```
python synchroniser.py
```

---

## Demonstration Scenario: Handling Concurrent Double-Sales

The test suite simulates a real-world race condition where two asynchronous customer orders exceed global stock:

- Initial State:
    - Total system pool for ROBOT-CLEANER-X1: 5 units
    - WH-London: 3 units
    - WH-Manchester: 2 units
    - WH-Birmingham: 0 units


- Concurrent Operations:
    - Customer A orders 3 units at WH-London (timestamp: $t = 0.01\text{s}$).
    - Customer B orders 3 units at WH-Manchester (timestamp: $t = 0.03\text{s}$, before London's state propagates).
    - Naive systems would commit both, selling 6 units out of 5 available.


- Agent Resolution:

  1. Both orders are accepted optimistically at the local warehouse level.
  2. The Synchroniser Agent pulls the uncommitted transactions and passes them to the Authoritative Ledger.
  3. The Ledger commits Customer A (earlier timestamp) and flags Customer B as an over-allocation conflict.
  4. The Agent dispatches an automated rollback to WH-Manchester, restoring its 2 units.
  5. The Agent evaluates cross-node variance and initiates a 1-unit transfer from Manchester to London, ensuring balanced buffer distribution.
  6. Final State: 2 units remain globally, physical stock matches the ledger exactly, and double-allocation is averted.

---

## What I Would Do Next With More Time
Distributed Consensus Engine: Replace the in-memory central ledger with a distributed Raft consensus cluster (such as etcd or HashiCorp Raft) to eliminate single points of failure and guarantee linearisability across network partitions.

Split Order Fulfilment: Coordinate multi-warehouse split shipping when a requested order exceeds single-node stock, fulfilling available items locally and back-ordering remainder units.

Idempotency & Deduplication Tokens: Implement UUID-based idempotency keys and exponential backoff retry routines to handle transient network drops, duplicate deliveries, and stale acknowledgements.

Predictive Stock Rebalancing: Enhance the static balancing module with historical demand forecasting and regional transport cost metrics to position safety buffers closer to active consumer nodes.
