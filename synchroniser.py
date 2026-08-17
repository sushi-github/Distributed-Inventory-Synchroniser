"""
Distributed Concurrent Inventory Synchroniser
Implements an autonomous agent that detects race conditions, double-allocations,
and out-of-order mutations across three distributed warehouse nodes.
"""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import logging
import random
from typing import Dict, List, Optional, Tuple
import uuid

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("SyncAgent")


class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    COMMITTED = "COMMITTED"
    REJECTED_OVERALLOCATION = "REJECTED_OVERALLOCATION"
    VOIDED = "VOIDED"


@dataclass
class OrderEvent:
    event_id: str
    warehouse_id: str
    sku: str
    quantity: int
    client_timestamp: datetime
    status: TransactionStatus = TransactionStatus.PENDING


@dataclass
class StockAdjustment:
    sku: str
    warehouse_id: str
    delta: int
    reason: str


class MockWarehouseAPI:
    """
    Simulates an independent warehouse node with isolated state,
    variable network latency, and optimistic local checkout.
    """

    def __init__(self, warehouse_id: str, initial_stock: Dict[str, int]):
        self.warehouse_id = warehouse_id
        self._stock: Dict[str, int] = initial_stock.copy()
        self._uncommitted_events: List[OrderEvent] = []
        self._lock = asyncio.Lock()

    async def simulate_latency(self, min_ms: int = 40, max_ms: int = 180):
        await asyncio.sleep(random.uniform(min_ms, max_ms) / 1000.0)

    async def get_stock_level(self, sku: str) -> int:
        await self.simulate_latency(20, 60)
        async with self._lock:
            return self._stock.get(sku, 0)

    async def place_order_optimistic(self, sku: str, quantity: int) -> Optional[OrderEvent]:
        """Local node accepts order if local cached stock permits, without cross-node checks."""
        await self.simulate_latency(30, 100)
        async with self._lock:
            current_local = self._stock.get(sku, 0)
            if current_local >= quantity:
                self._stock[sku] = current_local - quantity
                event = OrderEvent(
                    event_id=str(uuid.uuid4())[:8],
                    warehouse_id=self.warehouse_id,
                    sku=sku,
                    quantity=quantity,
                    client_timestamp=datetime.now(timezone.utc),
                    status=TransactionStatus.PENDING
                )
                self._uncommitted_events.append(event)
                logger.info(
                    f"[{self.warehouse_id}] Optimistically accepted Order {event.event_id} "
                    f"for {quantity}x {sku}. Local remaining: {self._stock[sku]}"
                )
                return event
            else:
                logger.warning(
                    f"[{self.warehouse_id}] Order failed locally: Insufficient stock for {quantity}x {sku} "
                    f"(Have: {current_local})"
                )
                return None

    async def pull_uncommitted_events(self) -> List[OrderEvent]:
        await self.simulate_latency(20, 50)
        async with self._lock:
            events = list(self._uncommitted_events)
            self._uncommitted_events.clear()
            return events

    async def apply_adjustment(self, sku: str, delta: int, reason: str):
        """Used by the synchronisation agent to correct inventory or rebalance."""
        await self.simulate_latency(30, 80)
        async with self._lock:
            current = self._stock.get(sku, 0)
            self._stock[sku] = max(0, current + delta)
            logger.info(
                f"[{self.warehouse_id}] Corrective Adjustment: {delta:+d} {sku} ({reason}). "
                f"New Balance: {self._stock[sku]}"
            )


class AuthoritativeLedger:
    """
    Immutable, serialised event log acting as the global source of truth.
    Maintains authoritative total balance and resolves race conflicts.
    """

    def __init__(self, initial_totals: Dict[str, int]):
        self._total_stock: Dict[str, int] = initial_totals.copy()
        self._committed_events: List[OrderEvent] = []
        self._lock = asyncio.Lock()

    async def process_batch(self, events: List[OrderEvent]) -> Tuple[List[OrderEvent], List[OrderEvent]]:
        """
        Sorts incoming concurrent events by client timestamp (Lamport/wall clock priority)
        and commits them against available total pool.
        """
        async with self._lock:
            # Sort chronologically to resolve concurrent out-of-order arrivals deterministically
            sorted_events = sorted(events, key=lambda e: e.client_timestamp)
            accepted: List[OrderEvent] = []
            rejected: List[OrderEvent] = []

            for ev in sorted_events:
                available = self._total_stock.get(ev.sku, 0)
                if available >= ev.quantity:
                    self._total_stock[ev.sku] = available - ev.quantity
                    ev.status = TransactionStatus.COMMITTED
                    self._committed_events.append(ev)
                    accepted.append(ev)
                    logger.info(
                        f"[Ledger] COMMITTED Order {ev.event_id} from {ev.warehouse_id} "
                        f"({ev.quantity}x {ev.sku}). Global remaining: {self._total_stock[ev.sku]}"
                    )
                else:
                    ev.status = TransactionStatus.REJECTED_OVERALLOCATION
                    rejected.append(ev)
                    logger.error(
                        f"[Ledger] CONFLICT DETECTED: Order {ev.event_id} from {ev.warehouse_id} "
                        f"attempted to claim {ev.quantity}x {ev.sku}, but only {available} remained! REJECTING."
                    )

            return accepted, rejected

    async def get_global_stock(self, sku: str) -> int:
        async with self._lock:
            return self._total_stock.get(sku, 0)


class InventorySynchroniserAgent:
    """
    Autonomous multi-step coordinator.
    Steps:
      1. Sense / Query: Ingest states and pending mutations across all warehouse nodes.
      2. Conflict Detection: Submit batch to Authoritative Ledger to detect oversells.
      3. Resolution: Void and reverse local allocations for rejected transactions.
      4. Dynamic Rebalancing: Redistribute surplus items to depleted nodes based on capacity targets.
    """

    def __init__(
        self,
        warehouses: Dict[str, MockWarehouseAPI],
        ledger: AuthoritativeLedger,
        rebalance_threshold: int = 1
    ):
        self.warehouses = warehouses
        self.ledger = ledger
        self.rebalance_threshold = rebalance_threshold

    async def run_synchronisation_cycle(self, sku: str):
        logger.info(f"=== Starting Synchronisation & Reconciliation Cycle for {sku} ===")

        # Step 1: Query uncommitted events from all distributed nodes concurrently
        tasks = [wh.pull_uncommitted_events() for wh in self.warehouses.values()]
        event_batches = await asyncio.gather(*tasks)
        all_pending_events: List[OrderEvent] = [ev for batch in event_batches for ev in batch]

        if not all_pending_events:
            logger.info(f"No pending transactions across nodes for {sku}.")
        else:
            logger.info(f"Collected {len(all_pending_events)} uncommitted events across nodes.")

            # Step 2: Validate against the Source-of-Truth Ledger
            accepted, rejected = await self.ledger.process_batch(all_pending_events)

            # Step 3: Handle conflicts and rollbacks
            if rejected:
                logger.warning(f"Resolving {len(rejected)} conflict(s)...")
                rollback_tasks = []
                for failed_ev in rejected:
                    wh = self.warehouses[failed_ev.warehouse_id]
                    # Restore the optimistically deducted stock on the local warehouse
                    rollback_tasks.append(
                        wh.apply_adjustment(
                            sku=failed_ev.sku,
                            delta=failed_ev.quantity,
                            reason=f"Rollback Conflict on Order {failed_ev.event_id}"
                        )
                    )
                await asyncio.gather(*rollback_tasks)

        # Step 4: Audit total physical distribution versus Ledger
        await self._rebalance_inventory(sku)
        logger.info(f"=== Synchronisation Cycle Completed for {sku} ===\n")

    async def _rebalance_inventory(self, sku: str):
        """
        Calculates inventory skew across nodes and dispatches stock transfers
        to prevent future localized out-of-stock lockouts.
        """
        # Collect current warehouse levels concurrently
        wh_levels = {}
        for wh_id, wh in self.warehouses.items():
            wh_levels[wh_id] = await wh.get_stock_level(sku)

        physical_total = sum(wh_levels.values())
        authoritative_total = await self.ledger.get_global_stock(sku)

        # Invariant Verification
        if physical_total != authoritative_total:
            raise RuntimeError(
                f"Critical Invariant Breach: Physical stock sum ({physical_total}) "
                f"!= Ledger authoritative balance ({authoritative_total})"
            )

        logger.info(f"Audit Verified: Total physical stock ({physical_total}) matches Ledger exactly.")

        if physical_total == 0:
            logger.info("Stock depleted globally. Rebalancing skipped.")
            return

        # Target even distribution
        target_per_node = physical_total // len(self.warehouses)
        remainder = physical_total % len(self.warehouses)

        surplus_nodes = []
        deficit_nodes = []

        sorted_nodes = sorted(wh_levels.keys())
        for idx, node_id in enumerate(sorted_nodes):
            # Allocate remainder units to leading nodes
            ideal = target_per_node + (1 if idx < remainder else 0)
            diff = wh_levels[node_id] - ideal
            if diff > self.rebalance_threshold:
                surplus_nodes.append((node_id, diff))
            elif diff < -self.rebalance_threshold:
                deficit_nodes.append((node_id, -diff))

        # Dispatch rebalancing transfers if imbalances exceed threshold
        for s_id, s_qty in surplus_nodes:
            for d_id, d_qty in deficit_nodes:
                transfer_amount = min(s_qty, d_qty)
                if transfer_amount > 0:
                    logger.info(
                        f"[Rebalancer] Transferring {transfer_amount}x {sku} from {s_id} -> {d_id} to smooth demand buffer."
                    )
                    await self.warehouses[s_id].apply_adjustment(
                        sku, -transfer_amount, f"Transfer out to {d_id}"
                    )
                    await self.warehouses[d_id].apply_adjustment(
                        sku, transfer_amount, f"Transfer in from {s_id}"
                    )


async def run_concurrent_conflict_demo():
    """
    Demonstration Scenario:
    Total authoritative stock for 'ROBOT-CLEANER-X1' is 5 units.
    - WH-London has 3 units.
    - WH-Manchester has 2 units.
    - WH-Birmingham has 0 units.

    Concurrent Simulation:
    - Customer A buys 3 units at WH-London at t = 0.00s.
    - Customer B buys 3 units at WH-Manchester at t = 0.02s (before London's update propagates).
    - Naive total claimed = 6 units (exceeds global pool of 5).
    - Synchroniser Agent intercepts, commits Customer A, rejects Customer B,
      recovers warehouse state, and rebalances remaining units.
    """
    sku = "ROBOT-CLEANER-X1"
    initial_allocations = {
        "WH-London": 3,
        "WH-Manchester": 2,
        "WH-Birmingham": 0
    }
    total_physical = sum(initial_allocations.values())

    print("=" * 70)
    print("STARTING DISTRIBUTED INVENTORY SYNCHRONISER SUITE")
    print(f"SKU: {sku} | Total System Pool: {total_physical}")
    print(f"Initial Distribution: {initial_allocations}")
    print("=" * 70)

    # Instantiate Nodes and Ledger
    warehouses = {
        name: MockWarehouseAPI(name, {sku: count})
        for name, count in initial_allocations.items()
    }
    ledger = AuthoritativeLedger({sku: total_physical})
    agent = InventorySynchroniserAgent(warehouses, ledger, rebalance_threshold=1)

    # Step 1: Simulate concurrent sales arriving simultaneously
    print("\n--- Triggering Asynchronous Competing Orders ---")

    async def place_london_order():
        # Arrives slightly earlier
        await asyncio.sleep(0.01)
        return await warehouses["WH-London"].place_order_optimistic(sku, quantity=3)

    async def place_manchester_order():
        # Arrives slightly later due to network latency
        await asyncio.sleep(0.03)
        return await warehouses["WH-Manchester"].place_order_optimistic(sku, quantity=3)

    # Run orders concurrently
    order_a, order_b = await asyncio.gather(
        place_london_order(),
        place_manchester_order()
    )

    # Step 2: Run Agent Sync Cycle
    print("\n--- Running Agent Reconciliation & Rebalance Loop ---")
    await agent.run_synchronisation_cycle(sku)

    # Step 3: Final State Verification
    print("--- Final Verified State Post-Reconciliation ---")
    final_levels = {
        wh_id: await wh.get_stock_level(sku)
        for wh_id, wh in warehouses.items()
    }
    final_global = await ledger.get_global_stock(sku)

    print(f"Authoritative Ledger Balance: {final_global}")
    print(f"Physical Stock Across Warehouses: {final_levels}")
    print(f"Sum of Physical Stock: {sum(final_levels.values())}")

    assert sum(final_levels.values()) == final_global, "Validation Failed: Stock mismatch!"
    assert final_global == 2, f"Validation Failed: Expected 2 units remaining, found {final_global}"
    print("\n[SUCCESS] Double-allocation prevented. Invariant integrity preserved (2 units remain).")


if __name__ == "__main__":
    asyncio.run(run_concurrent_conflict_demo())