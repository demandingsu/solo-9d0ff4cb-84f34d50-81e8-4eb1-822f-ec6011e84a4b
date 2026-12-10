"""存储抽象：旧库 / 新库实现同一接口，演练脚本用内存实现。"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Optional, List

from .models import Seal


class SealRepository(ABC):
    @abstractmethod
    def get(self, seal_no: int) -> Optional[Seal]:
        ...

    @abstractmethod
    def list_all(self) -> List[Seal]:
        ...

    @abstractmethod
    def max_seal_no(self) -> Optional[int]:
        ...

    @abstractmethod
    def next_seal_no(self, steel_no: str, net_weight) -> Seal:
        """原子新签：分配从未使用过的封签号并落库（版本 1）。"""
        ...

    @abstractmethod
    def reweigh(self, seal_no: int, net_weight) -> Seal:
        """按号复秤改重：净重覆盖、版本号 +1。封签不存在或已作废返回 None。"""
        ...

    @abstractmethod
    def void(self, seal_no: int) -> Seal:
        """作废：仅 voided 置位、版本号 +1，幂等。封签不存在返回 None。"""
        ...

    @abstractmethod
    def upsert_versioned(self, seal: Seal) -> bool:
        """追平/双写落库：仅当目标行版本更旧时覆盖。
        返回 True 表示写入，False 表示目标行版本不低于事件版本而跳过
        （保证存量追平不会把已改/已作废的封签盖回旧值）。"""
        ...

    @abstractmethod
    def init_sequence(self, start: int) -> None:
        """停写旧库切流时初始化新库发号序列。"""
        ...

    @abstractmethod
    def bootstrap_sequence(self) -> None:
        """服务启动时引导发号序列：按当前库内最大封签号 +1 设置，
        保证本库自签号永远不会与回放进来的号段撞号。"""
        ...

    @abstractmethod
    def freeze_writes(self) -> None:
        """停写旧库：冻结旧库写入（应用层 + 数据库角色只读双保险）。"""
        ...
