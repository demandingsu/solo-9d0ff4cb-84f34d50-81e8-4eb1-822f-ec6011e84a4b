"""内存实现：纯标准库本地演练脚本使用，与 PG/Redis 实现遵循同一接口契约。"""
from __future__ import annotations

import threading
import time
from typing import Optional, List

from .models import Seal, round_weight
from .repository import SealRepository
from .queue import EventQueue
from .state import StateStore


class MemorySealRepository(SealRepository):
    def __init__(self, local_issue_enabled: bool = True):
        self._rows: dict[int, Seal] = {}
        self._lock = threading.RLock()
        self._frozen = False
        # 旧库默认可自签；新库在停写切流、序列对齐前禁止自签（只接收回放）
        self._local_issue_enabled = local_issue_enabled
        self._seq: Optional[int] = None

    def seed(self, seals: List[Seal]):
        """仅灌入存量数据；发号序列由 bootstrap_sequence() 显式对齐。"""
        with self._lock:
            for s in seals:
                self._rows[s.seal_no] = s

    def get(self, seal_no: int) -> Optional[Seal]:
        with self._lock:
            return self._rows.get(seal_no)

    def list_all(self) -> List[Seal]:
        with self._lock:
            return [self._rows[k] for k in sorted(self._rows)]

    def max_seal_no(self) -> Optional[int]:
        with self._lock:
            return max(self._rows) if self._rows else None

    def next_seal_no(self, steel_no: str, net_weight) -> Seal:
        with self._lock:
            self._check_writable()
            if not self._local_issue_enabled:
                raise RuntimeError("新库发号序列尚未在切流时对齐，禁止本地自签")
            if self._seq is None:
                self._seq = (max(self._rows) + 1) if self._rows else 1
            no = self._seq
            self._seq += 1
            if no in self._rows:  # 双保险：封签号永不重复
                raise RuntimeError(f"封签号冲突: {no}")
            seal = Seal(no, steel_no, round_weight(net_weight), False, 1)
            self._rows[no] = seal
            return seal

    def reweigh(self, seal_no: int, net_weight) -> Optional[Seal]:
        with self._lock:
            self._check_writable()
            cur = self._rows.get(seal_no)
            if cur is None or cur.voided:
                return None
            seal = Seal(cur.seal_no, cur.steel_no, round_weight(net_weight),
                        cur.voided, cur.version + 1)
            self._rows[seal_no] = seal
            return seal

    def void(self, seal_no: int) -> Optional[Seal]:
        with self._lock:
            self._check_writable()
            cur = self._rows.get(seal_no)
            if cur is None:
                return None
            if cur.voided:
                return cur  # 幂等
            seal = Seal(cur.seal_no, cur.steel_no, cur.net_weight, True, cur.version + 1)
            self._rows[seal_no] = seal
            return seal

    def upsert_versioned(self, seal: Seal) -> bool:
        with self._lock:
            self._check_writable()
            cur = self._rows.get(seal.seal_no)
            if cur is None:
                # 新库缺失该封签（首次回放/追平补齐），直接插入
                self._rows[seal.seal_no] = seal
                return True
            if cur.version >= seal.version:
                return False  # 目标行不旧，跳过：存量快照不得盖回新值
            self._rows[seal.seal_no] = seal
            return True

    def init_sequence(self, start: int) -> None:
        with self._lock:
            self._seq = start
            self._local_issue_enabled = True

    def bootstrap_sequence(self) -> None:
        with self._lock:
            if self._local_issue_enabled:
                self._seq = (max(self._rows) + 1) if self._rows else 1

    def freeze_writes(self) -> None:
        with self._lock:
            self._frozen = True

    @property
    def frozen(self) -> bool:
        return self._frozen

    def _check_writable(self):
        if self._frozen:
            raise RuntimeError("旧库已停写（只读冻结）")


class MemoryEventQueue(EventQueue):
    """严格单消费者顺序队列（对齐 Redis Streams 消费组语义）。

    - 出队与确认都在条件变量锁内完成，任何时刻最多一个事件处于“处理中”；
    - handler 抛错的事件保留在队首，恢复后重投，后续事件不得越过它；
    - 因此 pending 归零即所有已发布事件均已成功落库。
    """
    def __init__(self):
        self._cond = threading.Condition()
        self._items: list[dict] = []
        self._in_flight: Optional[dict] = None
        self._stopped = False

    def publish(self, event: dict) -> None:
        with self._cond:
            self._items.append(event)
            self._cond.notify_all()

    def consume_forever(self, handler) -> None:
        while not self._stopped:
            with self._cond:
                while not self._items and not self._stopped:
                    self._cond.wait(timeout=0.2)
                if self._stopped:
                    return
                event = self._items.pop(0)   # 锁内出队，全局唯一 in-flight
                self._in_flight = event
            try:
                handler(event)
            except Exception:
                # 模拟故障：失败事件放回队首、不确认，退避后下一轮重投（顺序严格保持）
                with self._cond:
                    self._items.insert(0, event)
                    self._in_flight = None
                    self._cond.notify_all()
                    self._cond.wait(timeout=0.1)
                continue
            with self._cond:
                self._in_flight = None
                self._cond.notify_all()

    def pending(self) -> int:
        with self._cond:
            return len(self._items) + (1 if self._in_flight is not None else 0)

    def wait_drained(self, timeout: float = 10.0) -> None:
        """阻塞等待所有已发布事件被消费者成功确认（无排队、无 in-flight）。"""
        deadline = time.monotonic() + timeout
        with self._cond:
            while self._items or self._in_flight is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"队列未在 {timeout}s 内排空：排队 {len(self._items)}，"
                        f"处理中 {self._in_flight is not None}")
                self._cond.wait(timeout=min(0.1, remaining))

    def stop(self):
        with self._cond:
            self._stopped = True
            self._cond.notify_all()


class MemoryStateStore(StateStore):
    def __init__(self):
        self._lock = threading.RLock()
        self._stage = self.DUAL_WRITE
        self._fault = False
        self._load = self.LOAD_STOPPED
        self._counters: dict[str, int] = {}
        self._reconcile: Optional[dict] = None
        self._ledgers: dict[str, dict] = {}
        self._load_stats: dict[str, dict] = {}

    def get_stage(self) -> str:
        with self._lock:
            return self._stage

    def set_stage(self, stage: str) -> None:
        with self._lock:
            self._stage = stage

    def get_fault(self) -> bool:
        with self._lock:
            return self._fault

    def set_fault(self, on: bool) -> None:
        with self._lock:
            self._fault = on

    def get_load_control(self) -> str:
        with self._lock:
            return self._load

    def set_load_control(self, state: str) -> None:
        with self._lock:
            self._load = state

    def incr_counter(self, name: str, amount: int = 1) -> int:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + amount
            return self._counters[name]

    def get_counters(self) -> dict:
        with self._lock:
            return dict(self._counters)

    def reset_counters(self) -> None:
        with self._lock:
            self._counters.clear()

    def save_reconcile(self, payload: dict) -> None:
        with self._lock:
            self._reconcile = payload

    def get_reconcile(self):
        with self._lock:
            return dict(self._reconcile) if self._reconcile else None

    def save_ledger(self, client_id: str, payload: dict) -> None:
        with self._lock:
            self._ledgers[client_id] = payload

    def list_ledgers(self) -> dict:
        with self._lock:
            return dict(self._ledgers)

    def save_load_stats(self, client_id: str, payload: dict) -> None:
        with self._lock:
            self._load_stats[client_id] = payload

    def list_load_stats(self) -> dict:
        with self._lock:
            return dict(self._load_stats)
