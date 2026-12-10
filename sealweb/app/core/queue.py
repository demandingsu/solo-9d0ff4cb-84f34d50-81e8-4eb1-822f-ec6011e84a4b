"""消息队列抽象：生产端双写发事件，消费端按版本保护回放进新库。"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Callable


class EventQueue(ABC):
    @abstractmethod
    def publish(self, event: dict) -> None:
        ...

    @abstractmethod
    def consume_forever(self, handler: Callable[[dict], None]) -> None:
        """单消费者顺序回放；handler 抛错时消息不确认，故障恢复后重投。"""
        ...

    @abstractmethod
    def pending(self) -> int:
        """未回放完成的消息数（追平判定与切流前置条件）。"""
        ...

    def wait_drained(self, timeout: float = 30.0) -> None:
        """阻塞等待所有已发布事件被成功确认。默认基于 pending 轮询，
        内存实现用条件变量提供更严格的同步。"""
        import time as _time
        deadline = _time.monotonic() + timeout
        while _time.monotonic() < deadline:
            if self.pending() == 0:
                return
            _time.sleep(0.1)
        raise TimeoutError(f"队列在 {timeout}s 内未排空，仍有 {self.pending()} 条事件")
