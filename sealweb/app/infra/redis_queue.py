"""Redis Streams 消息队列实现。

- 双写事件 XADD 进 stream，消费组单消费者顺序回放；
- handler 抛错时不 XACK，消息留在 PEL 中，故障恢复后重投（零丢单）；
- pending() = 未确认的 PEL 长度 + stream 中尚未投递给消费组的新消息。
"""
from __future__ import annotations

import json
import time

import redis

from ..core.queue import EventQueue

STREAM = "seal:events"
GROUP = "seal-replayers"
CONSUMER = "sealweb-replayer-1"


class RedisEventQueue(EventQueue):
    def __init__(self, url: str):
        self.r = redis.Redis.from_url(url, decode_responses=True)
        self._ensure_group()

    def _ensure_group(self) -> None:
        for _ in range(30):
            try:
                self.r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
                return
            except redis.exceptions.ResponseError as exc:
                if "BUSYGROUP" in str(exc):
                    return
                time.sleep(1)
        raise RuntimeError("无法创建 Redis 消费组")

    def publish(self, event: dict) -> None:
        self.r.xadd(STREAM, {"data": json.dumps(event, ensure_ascii=False)})

    def consume_forever(self, handler) -> None:
        while True:
            try:
                resp = self.r.xreadgroup(GROUP, CONSUMER, streams={STREAM: ">"},
                                         count=10, block=5000)
            except redis.exceptions.RedisError:
                time.sleep(1)
                continue
            if not resp:
                # 没有新消息时，检查故障期间留在 PEL 的未确认消息并重投
                self._replay_pel(handler)
                continue
            for _stream, messages in resp:
                for msg_id, fields in messages:
                    self._handle(handler, msg_id, fields)

    def _replay_pel(self, handler) -> None:
        pel = self.r.xpending_range(STREAM, GROUP, min="-", max="+", count=10)
        for item in pel:
            msg_id = item["message_id"]
            entries = self.r.xrange(STREAM, min=msg_id, max=msg_id)
            if entries:
                self._handle(handler, msg_id, entries[0][1])

    def _handle(self, handler, msg_id: str, fields: dict) -> None:
        event = json.loads(fields["data"])
        try:
            handler(event)
        except Exception:
            # 模拟新库写入故障：不 ACK，消息保留在 PEL，退避后由 _replay_pel 重投
            time.sleep(0.2)
            return
        self.r.xack(STREAM, GROUP, msg_id)

    def pending(self) -> int:
        try:
            info = self.r.xpending(STREAM, GROUP)
        except redis.exceptions.ResponseError:
            return 0
        pel = info.get("pending", 0) if info else 0
        # stream 总长度 - 已投递给消费组的位置，得到尚未投递的新消息
        total = self.r.xlen(STREAM)
        groups = self.r.xinfo_groups(STREAM)
        delivered = 0
        for g in groups:
            lag = g.get("lag")
            if lag is not None:
                return int(pel) + int(lag)
            last = g.get("last-delivered-id", "0-0")
            delivered = max(delivered, int(str(last).split("-")[0]))
        head = self.r.xrange(STREAM, min="-", max="+", count=1)
        head_id = int(head[0][0].split("-")[0]) if head else 0
        unread = max(0, total - max(0, delivered - head_id + 1))
        return int(pel) + unread

    def wait_drained(self, timeout: float = 30.0) -> None:
        """阻塞等待 PEL 与未投递消息全部归零（切读/切流前置条件）。"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.pending() == 0:
                return
            time.sleep(0.1)
        raise TimeoutError(f"Redis 队列在 {timeout}s 内未排空，仍有 {self.pending()} 条事件")
