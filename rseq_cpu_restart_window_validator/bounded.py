"""Bounded containers and tenant-aware fair queue.

Every container enforces both an item count and an estimated byte budget.
Queues use hard backpressure by default; event logs may evict oldest records
and explicitly count evictions so capacity behavior is observable.
"""

from __future__ import annotations

import json
import sys
from collections import deque
from typing import Any, Callable, Deque, Dict, Iterable, Iterator, List, Optional, Tuple

from .errors import CapacityExceeded


def estimate_bytes(value: Any) -> int:
    """Estimate the in-memory footprint used by a bounded record."""

    explicit = getattr(value, "estimated_bytes", None)
    if isinstance(explicit, int) and explicit > 0:
        return explicit
    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        try:
            payload = json.dumps(to_dict(), sort_keys=True, ensure_ascii=False, default=str)
            return len(payload.encode("utf-8")) + 64
        except (TypeError, ValueError):
            pass
    try:
        payload = json.dumps(value, sort_keys=True, ensure_ascii=False, default=str)
        return len(payload.encode("utf-8")) + 64
    except (TypeError, ValueError):
        return max(64, sys.getsizeof(value))


class BoundedQueue:
    """FIFO queue with count and byte caps."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self._items: Deque[Any] = deque()
        self._sizes: Deque[int] = deque()
        self.total_bytes = 0
        self.rejected = 0

    def offer(self, item: Any, size: Optional[int] = None) -> bool:
        item_size = int(size if size is not None else estimate_bytes(item))
        if len(self._items) >= self.max_items or self.total_bytes + item_size > self.max_bytes:
            self.rejected += 1
            return False
        self._items.append(item)
        self._sizes.append(item_size)
        self.total_bytes += item_size
        return True

    def put(self, item: Any, size: Optional[int] = None) -> None:
        if not self.offer(item, size):
            raise CapacityExceeded(
                f"{self.name} capacity exceeded: items={len(self._items)}/{self.max_items} "
                f"bytes={self.total_bytes}/{self.max_bytes}"
            )

    def append(self, item: Any, size: Optional[int] = None) -> None:
        self.put(item, size)

    def popleft(self) -> Any:
        item = self._items.popleft()
        self.total_bytes -= self._sizes.popleft()
        return item

    def pop(self) -> Any:
        return self.popleft()

    def peek(self) -> Any:
        return self._items[0]

    def remove_if(self, predicate: Callable[[Any], bool]) -> int:
        removed = 0
        kept_items: Deque[Any] = deque()
        kept_sizes: Deque[int] = deque()
        for item, size in zip(self._items, self._sizes):
            if predicate(item):
                self.total_bytes -= size
                removed += 1
            else:
                kept_items.append(item)
                kept_sizes.append(size)
        self._items = kept_items
        self._sizes = kept_sizes
        return removed

    def clear(self) -> None:
        self._items.clear()
        self._sizes.clear()
        self.total_bytes = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._items)

    def __contains__(self, item: Any) -> bool:
        return item in self._items

    def stats(self) -> Dict[str, int]:
        return {
            "name": self.name,
            "items": len(self._items),
            "maxItems": self.max_items,
            "bytes": self.total_bytes,
            "maxBytes": self.max_bytes,
            "rejected": self.rejected,
        }


class BoundedLog(BoundedQueue):
    """Ring/event log that evicts oldest records when necessary."""

    def __init__(self, name: str, max_items: int, max_bytes: int):
        super().__init__(name, max_items, max_bytes)
        self.evicted_items = 0
        self.evicted_bytes = 0

    def append_evict_oldest(self, item: Any, size: Optional[int] = None) -> int:
        item_size = int(size if size is not None else estimate_bytes(item))
        evicted = 0
        while (
            len(self._items) >= self.max_items
            or self.total_bytes + item_size > self.max_bytes
        ) and self._items:
            old = self.popleft()
            # popleft() already subtracted the record's tracked size.
            # The size deque entry was consumed with it; estimate the old
            # record only for observable eviction accounting.
            self.evicted_bytes += estimate_bytes(old)
            evicted += 1
            self.evicted_items += 1
        if len(self._items) >= self.max_items or self.total_bytes + item_size > self.max_bytes:
            raise CapacityExceeded(f"{self.name} single record exceeds byte budget")
        self._items.append(item)
        self._sizes.append(item_size)
        self.total_bytes += item_size
        return evicted


class BoundedMap:
    """Insertion-ordered map with count/byte caps and optional LRU eviction."""

    def __init__(self, name: str, max_items: int, max_bytes: int, evict_oldest: bool = False):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.evict_oldest = evict_oldest
        self._data: Dict[str, Any] = {}
        self._sizes: Dict[str, int] = {}
        self.total_bytes = 0
        self.rejected = 0
        self.evicted_items = 0

    def put(self, key: str, value: Any, size: Optional[int] = None) -> None:
        item_size = int(size if size is not None else estimate_bytes(value))
        if key in self._data:
            self.total_bytes -= self._sizes[key]
            self._data[key] = value
            self._sizes[key] = item_size
            self.total_bytes += item_size
            return
        while (
            len(self._data) >= self.max_items
            or self.total_bytes + item_size > self.max_bytes
        ) and self._data:
            if not self.evict_oldest:
                self.rejected += 1
                raise CapacityExceeded(
                    f"{self.name} capacity exceeded: items={len(self._data)}/{self.max_items} "
                    f"bytes={self.total_bytes}/{self.max_bytes}"
                )
            old_key = next(iter(self._data))
            self.pop(old_key)
            self.evicted_items += 1
        if len(self._data) >= self.max_items or self.total_bytes + item_size > self.max_bytes:
            self.rejected += 1
            raise CapacityExceeded(f"{self.name} record {key} exceeds capacity")
        self._data[key] = value
        self._sizes[key] = item_size
        self.total_bytes += item_size

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def keys(self) -> Iterable[str]:
        return self._data.keys()

    def values(self) -> Iterable[Any]:
        return self._data.values()

    def items(self) -> Iterable[Tuple[str, Any]]:
        return self._data.items()

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        self.total_bytes -= self._sizes.pop(key)
        return value

    def stats(self) -> Dict[str, int]:
        return {
            "name": self.name,
            "items": len(self._data),
            "maxItems": self.max_items,
            "bytes": self.total_bytes,
            "maxBytes": self.max_bytes,
            "rejected": self.rejected,
            "evicted": self.evicted_items,
        }


class FairQueue:
    """Per-tenant FIFO queues with weighted least-service selection.

    A tenant can have a per-tenant item cap and entries may carry
    ``available_at`` for retry backoff.  Selection is deterministic and never
    lets one tenant's large backlog hide another tenant's head entry.
    """

    def __init__(
        self,
        name: str,
        max_items: int,
        max_bytes: int,
        per_tenant_items: int,
        weights: Optional[Dict[str, float]] = None,
    ):
        self.name = name
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.per_tenant_items = per_tenant_items
        self.weights = dict(weights or {})
        self._queues: Dict[str, Deque[Any]] = {}
        self._sizes: Dict[str, Deque[int]] = {}
        self.total_items = 0
        self.total_bytes = 0
        self.tenant_served: Dict[str, int] = {}
        self.rejected_tenant_quota = 0
        self.rejected_global_full = 0

    def set_weight(self, tenant_id: str, weight: float) -> None:
        self.weights[tenant_id] = max(0.1, float(weight))

    def add(self, entry: Any, size: Optional[int] = None) -> Tuple[bool, str]:
        tenant_id = str(getattr(entry, "tenant_id"))
        item_size = int(size if size is not None else estimate_bytes(entry))
        queue = self._queues.setdefault(tenant_id, deque())
        sizes = self._sizes.setdefault(tenant_id, deque())
        if len(queue) >= self.per_tenant_items:
            self.rejected_tenant_quota += 1
            return False, "TENANT_QUOTA_EXCEEDED"
        if self.total_items >= self.max_items or self.total_bytes + item_size > self.max_bytes:
            self.rejected_global_full += 1
            return False, "GLOBAL_QUEUE_FULL"
        queue.append(entry)
        sizes.append(item_size)
        self.total_items += 1
        self.total_bytes += item_size
        return True, "OK"

    def _eligible_tenants(self, at_ms: Optional[int]) -> List[str]:
        eligible: List[str] = []
        for tenant_id, queue in self._queues.items():
            if not queue:
                continue
            head = queue[0]
            available_at = getattr(head, "available_at", 0) or 0
            if at_ms is None or int(available_at) <= int(at_ms):
                eligible.append(tenant_id)
        return eligible

    def pop(self, at_ms: Optional[int] = None) -> Optional[Any]:
        eligible = self._eligible_tenants(at_ms)
        if not eligible:
            return None
        tenant_id = min(
            eligible,
            key=lambda tid: (
                self.tenant_served.get(tid, 0) / self.weights.get(tid, 1.0),
                tid,
            ),
        )
        queue = self._queues[tenant_id]
        sizes = self._sizes[tenant_id]
        entry = queue.popleft()
        self.total_bytes -= sizes.popleft()
        self.total_items -= 1
        self.tenant_served[tenant_id] = self.tenant_served.get(tenant_id, 0) + 1
        if not queue:
            del self._queues[tenant_id]
            del self._sizes[tenant_id]
        return entry

    def peek_next(self, at_ms: Optional[int] = None) -> Optional[Any]:
        eligible = self._eligible_tenants(at_ms)
        if not eligible:
            return None
        tenant_id = min(
            eligible,
            key=lambda tid: (
                self.tenant_served.get(tid, 0) / self.weights.get(tid, 1.0),
                tid,
            ),
        )
        return self._queues[tenant_id][0]

    def remove_request(self, request_id: str) -> int:
        removed = 0
        for tenant_id, queue in list(self._queues.items()):
            sizes = self._sizes[tenant_id]
            kept: Deque[Any] = deque()
            kept_sizes: Deque[int] = deque()
            for entry, size in zip(queue, sizes):
                if getattr(entry, "request_id", None) == request_id:
                    self.total_items -= 1
                    self.total_bytes -= size
                    removed += 1
                else:
                    kept.append(entry)
                    kept_sizes.append(size)
            self._queues[tenant_id] = kept
            self._sizes[tenant_id] = kept_sizes
            if not kept:
                del self._queues[tenant_id]
                del self._sizes[tenant_id]
        return removed

    def tenant_lengths(self) -> Dict[str, int]:
        return {tid: len(q) for tid, q in self._queues.items() if q}

    def wait_times_ms(self, at_ms: int) -> Dict[str, List[int]]:
        result: Dict[str, List[int]] = {}
        for tenant_id, queue in self._queues.items():
            result[tenant_id] = [
                max(0, int(at_ms) - int(getattr(entry, "enqueued_at", at_ms)))
                for entry in queue
            ]
        return result

    def __len__(self) -> int:
        return self.total_items

    def __iter__(self) -> Iterator[Any]:
        for tenant_id in sorted(self._queues):
            yield from self._queues[tenant_id]

    def stats(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "items": self.total_items,
            "maxItems": self.max_items,
            "bytes": self.total_bytes,
            "maxBytes": self.max_bytes,
            "perTenantItems": self.per_tenant_items,
            "tenantLengths": self.tenant_lengths(),
            "tenantServed": dict(self.tenant_served),
            "rejectedTenantQuota": self.rejected_tenant_quota,
            "rejectedGlobalFull": self.rejected_global_full,
        }
