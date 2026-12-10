"""封签服务容器入口：连接旧库/新库/MQ，启动事件回放线程与 HTTP 服务。"""
from __future__ import annotations

import os
import time

from .core.service import SealService
from .core.state import StateStore
from .http_app import build_server
from .infra.pg import PgSealRepository
from .infra.redis_queue import RedisEventQueue
from .infra.redis_state import RedisStateStore


def wait_until(desc: str, check, attempts: int = 60, interval: float = 1.0):
    for i in range(attempts):
        try:
            if check():
                return
        except Exception as exc:  # noqa: BLE001
            print(f"[sealweb] 等待 {desc} 就绪（{i + 1}/{attempts}）：{exc}")
        time.sleep(interval)
    raise RuntimeError(f"{desc} 在 {attempts} 次尝试后仍不可用")


def main() -> None:
    old_dsn = os.environ["OLD_DB_DSN"]
    new_dsn = os.environ["NEW_DB_DSN"]
    redis_url = os.environ["REDIS_URL"]
    host = os.environ.get("SEALWEB_HOST", "0.0.0.0")
    port = int(os.environ.get("SEALWEB_PORT", "8080"))
    old_role = os.environ.get("OLD_DB_ROLE", "seal_old_app")

    def pg_ready(dsn: str, role: str) -> bool:
        repo = PgSealRepository(dsn, role)
        try:
            repo.list_all()
        finally:
            repo.conn.close()
        return True

    wait_until("旧库 PostgreSQL", lambda: pg_ready(old_dsn, old_role))
    wait_until("新库 PostgreSQL", lambda: pg_ready(new_dsn, "seal_new_app"))
    state = RedisStateStore(redis_url)
    wait_until("Redis", lambda: state.get_stage() is not None)

    old_db = PgSealRepository(old_dsn, old_role, local_issue_enabled=True)
    new_db = PgSealRepository(new_dsn, "seal_new_app", local_issue_enabled=False)
    # 旧库发号序列对齐到存量最大号 +1；新库自签保持禁用，停写切流时再对齐启用
    old_db.bootstrap_sequence()
    new_db.bootstrap_sequence()
    queue = RedisEventQueue(redis_url)
    service = SealService(old_db, new_db, queue, state)

    import threading
    consumer = threading.Thread(target=service.run_event_consumer,
                                name="event-replayer", daemon=True)
    consumer.start()

    server = build_server(service, state, host, port)
    print(f"[sealweb] 封签服务已启动：http://{host}:{port}（阶段 {state.get_stage()}）")
    server.serve_forever()


if __name__ == "__main__":
    main()
