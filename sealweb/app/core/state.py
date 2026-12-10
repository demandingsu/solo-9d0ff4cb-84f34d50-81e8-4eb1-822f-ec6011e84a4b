"""运行态存储抽象：阶段、故障开关、压测控制、计数与对账结果。"""
from __future__ import annotations

from abc import ABC, abstractmethod


class StateStore(ABC):
    # 切流阶段
    DUAL_WRITE = "DUAL_WRITE"          # 双写、读旧库
    CATCHING_UP = "CATCHING_UP"        # 追平进行中
    READ_NEW = "READ_NEW"              # 已切读新库、仍双写
    CUTOVER = "CUTOVER"                # 停写旧库完成，单写新库
    FALLBACK = "FALLBACK"              # 新库写入故障，退回旧库

    # 压测控制
    LOAD_RUNNING = "RUNNING"
    LOAD_STOPPED = "STOPPED"

    @abstractmethod
    def get_stage(self) -> str:
        ...

    @abstractmethod
    def set_stage(self, stage: str) -> None:
        ...

    @abstractmethod
    def get_fault(self) -> bool:
        ...

    @abstractmethod
    def set_fault(self, on: bool) -> None:
        ...

    @abstractmethod
    def get_load_control(self) -> str:
        ...

    @abstractmethod
    def set_load_control(self, state: str) -> None:
        ...

    @abstractmethod
    def incr_counter(self, name: str, amount: int = 1) -> int:
        ...

    @abstractmethod
    def get_counters(self) -> dict:
        ...

    @abstractmethod
    def reset_counters(self) -> None:
        ...

    @abstractmethod
    def save_reconcile(self, payload: dict) -> None:
        ...

    @abstractmethod
    def get_reconcile(self) -> dict | None:
        ...

    @abstractmethod
    def save_ledger(self, client_id: str, payload: dict) -> None:
        ...

    @abstractmethod
    def list_ledgers(self) -> dict:
        ...

    @abstractmethod
    def save_load_stats(self, client_id: str, payload: dict) -> None:
        ...

    @abstractmethod
    def list_load_stats(self) -> dict:
        ...
