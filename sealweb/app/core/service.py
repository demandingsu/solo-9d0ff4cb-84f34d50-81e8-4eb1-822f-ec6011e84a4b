"""封签服务核心编排：切流状态机、双写/退回、版本保护回放与对账。

切流阶段（StateStore 中定义）：
  DUAL_WRITE  双写（旧库主写 + MQ 回放入新库），读旧库
  CATCHING_UP 存量追平进行中，写读路径与双写一致
  READ_NEW    追平完成，切读新库，仍双写旧库
  CUTOVER     停写旧库完成，旧库冻结，单写单读新库
  FALLBACK    模拟新库写入故障，退回旧库单写单读（MQ 回放暂停，消息不丢）
"""
from __future__ import annotations

import datetime as _dt
import threading
from decimal import Decimal
from typing import Optional, List

from .models import Seal, round_weight
from .repository import SealRepository
from .queue import EventQueue
from .state import StateStore


class ServiceError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class SealService:
    def __init__(self, old_db: SealRepository, new_db: SealRepository,
                 queue: EventQueue, state: StateStore):
        self.old = old_db
        self.new = new_db
        self.queue = queue
        self.state = state
        self._lock = threading.RLock()
        self._prev_stage_before_fault: Optional[str] = None

    # ------------------------------------------------------------------ #
    # 压测端使用的业务接口
    # ------------------------------------------------------------------ #
    def issue(self, steel_no: str, net_weight) -> Seal:
        """新签：每次分配未用过的整数封签号。"""
        stage = self.state.get_stage()
        if stage == StateStore.CUTOVER:
            # 停写旧库后：新库序列发号，直接写新库
            return self.new.next_seal_no(steel_no, net_weight)

        seal = self.old.next_seal_no(steel_no, net_weight)
        if stage != StateStore.FALLBACK and not self.state.get_fault():
            self.queue.publish(self._event("UPSERT", seal))
        # 故障退回期间只写旧库，恢复后由重新追平补齐，新库不会漏单
        return seal

    def reweigh(self, seal_no: int, net_weight) -> Seal:
        """按号复秤改重。"""
        stage = self.state.get_stage()
        if stage == StateStore.CUTOVER:
            seal = self.new.reweigh(seal_no, net_weight)
            if seal is None:
                raise ServiceError(404, f"封签 {seal_no} 不存在或已作废，不能改重")
            return seal

        seal = self.old.reweigh(seal_no, net_weight)
        if seal is None:
            raise ServiceError(404, f"封签 {seal_no} 不存在或已作废，不能改重")
        if stage != StateStore.FALLBACK and not self.state.get_fault():
            self.queue.publish(self._event("UPSERT", seal))
        return seal

    def void(self, seal_no: int) -> Seal:
        """作废：幂等，已确认的作废全程保留。"""
        stage = self.state.get_stage()
        if stage == StateStore.CUTOVER:
            seal = self.new.void(seal_no)
            if seal is None:
                raise ServiceError(404, f"封签 {seal_no} 不存在")
            return seal

        seal = self.old.void(seal_no)
        if seal is None:
            raise ServiceError(404, f"封签 {seal_no} 不存在")
        if stage != StateStore.FALLBACK and not self.state.get_fault():
            self.queue.publish(self._event("UPSERT", seal))
        return seal

    def get(self, seal_no: int) -> Optional[Seal]:
        """查单：切读前读旧库，切读后读新库。"""
        stage = self.state.get_stage()
        repo = self.new if stage in (StateStore.READ_NEW, StateStore.CUTOVER) else self.old
        return repo.get(seal_no)

    def list_seals(self) -> List[Seal]:
        stage = self.state.get_stage()
        repo = self.new if stage in (StateStore.READ_NEW, StateStore.CUTOVER) else self.old
        return repo.list_all()

    # ------------------------------------------------------------------ #
    # 值班员切流操作
    # ------------------------------------------------------------------ #
    def start_catchup(self) -> dict:
        """第一步：追平同步。把旧库全量存量作为版本事件送入 MQ，由消费端按版本保护回放入新库。"""
        with self._lock:
            stage = self.state.get_stage()
            if self.state.get_fault():
                raise ServiceError(409, "新库写入故障模拟中，请先恢复再追平")
            # DUAL_WRITE 首次追平；READ_NEW 下故障恢复后重新追平（版本保护保证幂等安全）
            if stage not in (StateStore.DUAL_WRITE, StateStore.CATCHING_UP,
                             StateStore.READ_NEW):
                raise ServiceError(409, f"当前阶段 {stage} 不能启动追平")
            if stage != StateStore.READ_NEW:
                self.state.set_stage(StateStore.CATCHING_UP)

            sent = 0
            for seal in self.old.list_all():
                # 存量事件带旧库当前版本号；消费端仅在目标行版本更旧时覆盖，
                # 因此已改重/已作废的封签不会被存量快照盖回旧值
                self.queue.publish(self._event("SNAPSHOT", seal))
                sent += 1
            return {"stage": StateStore.CATCHING_UP, "snapshot_events": sent,
                    "pending": self.queue.pending()}

    def switch_read_new(self) -> dict:
        """第二步：切读新库（前置：追平事件全部回放完成）。"""
        with self._lock:
            stage = self.state.get_stage()
            if stage != StateStore.CATCHING_UP:
                raise ServiceError(409, f"当前阶段 {stage}，需先在追平阶段完成追平")
        # 锁外等待排空，避免长时间持有服务锁阻塞业务请求
        self.queue.wait_drained()
        with self._lock:
            pending = self.queue.pending()
            if pending:
                raise ServiceError(409, f"仍有 {pending} 条事件未追平，不能切读")
            self.state.set_stage(StateStore.READ_NEW)
            return {"stage": StateStore.READ_NEW}

    def cutover(self) -> dict:
        """第三步：停写旧库。先排空 MQ，再在服务锁内原子完成
        新库序列对齐（旧库最大号 +1）与旧库冻结，杜绝切流瞬间撞号。"""
        with self._lock:
            stage = self.state.get_stage()
            if stage != StateStore.READ_NEW:
                raise ServiceError(409, f"当前阶段 {stage}，需先切读新库才能停写旧库")
            if self.state.get_fault():
                raise ServiceError(409, "新库写入故障模拟中，不能停写旧库")
        self.queue.wait_drained()
        with self._lock:
            pending = self.queue.pending()
            if pending:
                raise ServiceError(409, f"仍有 {pending} 条事件未回放，不能停写旧库")

            max_no = self.old.max_seal_no()
            if max_no is not None:
                # 防护：新库不得存在超过对齐起点的封签，否则会与切流后新签撞号
                new_max = self.new.max_seal_no()
                if new_max is not None and new_max >= max_no + 1:
                    raise ServiceError(
                        409, f"新库最大号 {new_max} 与对齐起点 {max_no + 1} 冲突，终止切流")
                self.new.init_sequence(max_no + 1)
            self.state.set_stage(StateStore.CUTOVER)
            self.old.freeze_writes()  # 应用层拒写 + 旧库角色置只读
            return {"stage": StateStore.CUTOVER, "new_seq_next": (max_no or 0) + 1}

    def set_fault(self, on: bool) -> dict:
        """模拟/解除新库写入故障。故障期间 MQ 回放暂停（消息保留不丢），流量退回旧库。"""
        with self._lock:
            stage = self.state.get_stage()
            if on:
                if stage == StateStore.CUTOVER:
                    raise ServiceError(409, "已停写旧库，不能再模拟新库写入故障")
                if stage == StateStore.FALLBACK:
                    return {"stage": stage, "fault": True}
                self._prev_stage_before_fault = stage
                self.state.set_fault(True)
                self.state.set_stage(StateStore.FALLBACK)
            else:
                if stage != StateStore.FALLBACK:
                    return {"stage": stage, "fault": False}
                self.state.set_fault(False)
                self.state.set_stage(self._prev_stage_before_fault or StateStore.DUAL_WRITE)
            return {"stage": self.state.get_stage(), "fault": self.state.get_fault()}

    # ------------------------------------------------------------------ #
    # MQ 消费循环（容器启动时常驻线程）
    # ------------------------------------------------------------------ #
    def run_event_consumer(self) -> None:
        def handler(event: dict) -> None:
            if self.state.get_fault():
                # 故障期间不确认消息：事件留在队列里，恢复后重投，保证零丢单
                raise RuntimeError("simulated new-db write fault")
            seal = Seal(
                seal_no=int(event["seal_no"]),
                steel_no=event["steel_no"],
                net_weight=round_weight(event["net_weight"]),
                voided=bool(event["voided"]),
                version=int(event["version"]),
            )
            self.new.upsert_versioned(seal)

        self.queue.consume_forever(handler)

    # ------------------------------------------------------------------ #
    # 对账
    # ------------------------------------------------------------------ #
    def reconcile(self) -> dict:
        """逐单对账：
        - 旧库（切流后为冻结快照）中的每一单必须仍存在于新库，且新库版本不低于旧库
          （无丢失、无版本回退；停写后改重/作废只演进新库，旧库快照保持旧值是预期）；
        - 新库可额外包含停写旧库之后签发的新单（new_only 计数）；
        - 压测端已确认台账中的每一单必须与新库当前值逐单一致。
        """
        with self._lock:
            old_rows = {s.seal_no: s for s in self.old.list_all()}
            new_rows = {s.seal_no: s for s in self.new.list_all()}
            db_mismatch = self._diff_rows(old_rows, new_rows)
            new_only = sorted(set(new_rows) - set(old_rows))

            ledger_mismatch = []
            ledger_checked = 0
            for client_id, payload in self.state.list_ledgers().items():
                for item in payload.get("seals", []):
                    ledger_checked += 1
                    current = new_rows.get(int(item["seal_no"]))
                    problem = self._check_ledger_item(item, current)
                    if problem:
                        ledger_mismatch.append({"client": client_id, **problem})

            result = {
                "ts": _dt.datetime.now().isoformat(timespec="seconds"),
                "stage": self.state.get_stage(),
                "old_count": len(old_rows),
                "new_count": len(new_rows),
                "new_only_count": len(new_only),
                "new_only_sample": new_only[:20],
                # 旧库快照封签在新库零丢失、零版本回退
                "db_match": not db_mismatch,
                "db_mismatch_count": len(db_mismatch),
                "db_mismatch_sample": db_mismatch[:20],
                "ledger_checked": ledger_checked,
                "ledger_match": not ledger_mismatch,
                "ledger_mismatch_count": len(ledger_mismatch),
                "ledger_mismatch_sample": ledger_mismatch[:20],
            }
            self.state.save_reconcile(result)
            return result

    # ------------------------------------------------------------------ #
    def _check_ledger_item(self, item: dict, current: Optional[Seal]) -> Optional[dict]:
        """压测台账为周期性快照，允许新库在快照之后继续演进；
        真实故障只有两类：已确认封签丢失，或新库版本回退（被盖回旧值）。"""
        if current is None:
            return {"seal_no": item["seal_no"], "reason": "新库缺失已确认封签"}
        if current.steel_no != item["steel_no"]:
            return {"seal_no": item["seal_no"], "reason": "钢印号不一致",
                    "ledger": item["steel_no"], "new_db": current.steel_no}
        if current.version < int(item.get("version", 1)):
            return {"seal_no": item["seal_no"], "reason": "新库版本低于已确认台账（版本回退）",
                    "ledger_version": item.get("version"), "new_db_version": current.version}
        return None

    @staticmethod
    def _diff_rows(old_rows: dict, new_rows: dict) -> list:
        """旧库快照覆盖封签的完整性/版本对账：
        - 新库缺失 → 丢单；
        - 新库版本低于旧库 → 版本回退（被旧值盖回的典型故障）；
        停写后只在新库发生的内容演进（版本更高）不属于差异。
        新库独有的切流后新签由 new_only_count 单独呈现。"""
        mismatch = []
        for no in sorted(old_rows):
            o, n = old_rows[no], new_rows.get(no)
            if n is None:
                mismatch.append({"seal_no": no, "reason": "新库缺失旧库快照封签"})
                continue
            if n.version < o.version:
                mismatch.append({"seal_no": no, "reason": "新库版本低于旧库（版本回退）",
                                 "old": o.to_dict(), "new": n.to_dict()})
        return mismatch

    @staticmethod
    def _event(kind: str, seal: Seal) -> dict:
        return {
            "kind": kind,
            "seal_no": seal.seal_no,
            "steel_no": seal.steel_no,
            "net_weight": str(round_weight(seal.net_weight)),
            "voided": seal.voided,
            "version": seal.version,
        }
