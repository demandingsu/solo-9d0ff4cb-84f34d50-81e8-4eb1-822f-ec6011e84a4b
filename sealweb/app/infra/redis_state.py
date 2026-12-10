"""Redis 运行态存储：阶段、故障开关、压测控制、计数、对账结果与压测台账。"""
from __future__ import annotations

import json
from typing import Optional

import redis

from ..core.state import StateStore

K_STAGE = "seal:stage"
K_FAULT = "seal:fault"
K_LOAD = "seal:load:control"
K_COUNTERS = "seal:counters"
K_RECONCILE = "seal:reconcile"
K_LEDGER = "seal:ledger:"
K_LOAD_STATS = "seal:loadstats:"


class RedisStateStore(StateStore):
    def __init__(self, url: str):
        self.r = redis.Redis.from_url(url, decode_responses=True)
        if not self.r.exists(K_STAGE):
            self.r.set(K_STAGE, self.DUAL_WRITE)
        if not self.r.exists(K_LOAD):
            self.r.set(K_LOAD, self.LOAD_STOPPED)

    def get_stage(self) -> str:
        return self.r.get(K_STAGE) or self.DUAL_WRITE

    def set_stage(self, stage: str) -> None:
        self.r.set(K_STAGE, stage)

    def get_fault(self) -> bool:
        return self.r.get(K_FAULT) == "1"

    def set_fault(self, on: bool) -> None:
        self.r.set(K_FAULT, "1" if on else "0")

    def get_load_control(self) -> str:
        return self.r.get(K_LOAD) or self.LOAD_STOPPED

    def set_load_control(self, state: str) -> None:
        self.r.set(K_LOAD, state)

    def incr_counter(self, name: str, amount: int = 1) -> int:
        return int(self.r.hincrby(K_COUNTERS, name, amount))

    def get_counters(self) -> dict:
        return {k: int(v) for k, v in self.r.hgetall(K_COUNTERS).items()}

    def reset_counters(self) -> None:
        self.r.delete(K_COUNTERS)

    def save_reconcile(self, payload: dict) -> None:
        self.r.set(K_RECONCILE, json.dumps(payload, ensure_ascii=False))

    def get_reconcile(self) -> Optional[dict]:
        raw = self.r.get(K_RECONCILE)
        return json.loads(raw) if raw else None

    def save_ledger(self, client_id: str, payload: dict) -> None:
        self.r.set(K_LEDGER + client_id, json.dumps(payload, ensure_ascii=False))

    def list_ledgers(self) -> dict:
        out = {}
        for key in self.r.scan_iter(K_LEDGER + "*"):
            cid = key[len(K_LEDGER):]
            out[cid] = json.loads(self.r.get(key))
        return out

    def save_load_stats(self, client_id: str, payload: dict) -> None:
        self.r.set(K_LOAD_STATS + client_id, json.dumps(payload, ensure_ascii=False))

    def list_load_stats(self) -> dict:
        out = {}
        for key in self.r.scan_iter(K_LOAD_STATS + "*"):
            cid = key[len(K_LOAD_STATS):]
            out[cid] = json.loads(self.r.get(key))
        return out
