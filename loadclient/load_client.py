"""并发压测客户端（独立容器，纯标准库）。

行为：
- 轮询封签服务 /admin/status，按 load_control 启停工作线程；
- 持续混合执行：新签 40%、按号复秤改重 30%、作废 10%、查单 20%；
- 每次请求带重试，最终非 2xx 才计入 failed；迁移全流程（含退回）应保持 failed=0；
- 本地维护“已确认封签台账”（最近 N 单），周期回传给服务端用于逐单对账；
- 周期回传请求成败计数。
"""
from __future__ import annotations

import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from decimal import Decimal, ROUND_HALF_UP


class LoadClient:
    def __init__(self):
        self.base = os.environ.get("SEALWEB_URL", "http://sealweb:8080").rstrip("/")
        self.client_id = os.environ.get("CLIENT_ID", f"load-{random.randint(1000, 9999)}")
        self.threads = int(os.environ.get("WORKER_THREADS", "4"))
        self.interval = float(os.environ.get("OP_INTERVAL", "0.02"))
        self.ledger_max = int(os.environ.get("LEDGER_MAX", "300"))
        self.poll_interval = float(os.environ.get("POLL_INTERVAL", "0.5"))

        self.running = threading.Event()
        self.stop_all = threading.Event()
        self.lock = threading.RLock()
        self.known_seals: dict[int, dict] = {}   # seal_no -> {steel_no, net_weight, voided}
        self.ledger: deque[dict] = deque(maxlen=self.ledger_max)
        self.stats = {"ok": 0, "failed": 0, "issue": 0, "reweigh": 0,
                      "void": 0, "query": 0, "retries": 0}
        self.current_stage = "UNKNOWN"

    # ------------------------------------------------------------------ #
    def http(self, method: str, path: str, payload: dict | None = None,
             retries: int = 5) -> tuple[int, dict]:
        data = None
        headers = {"Content-Type": "application/json"}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
        last_status, last_body = 0, {"error": "未发出请求"}
        for attempt in range(retries):
            try:
                req = urllib.request.Request(self.base + path, data=data,
                                             headers=headers, method=method)
                with urllib.request.urlopen(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                last_status, last_body = exc.code, {"error": exc.read().decode("utf-8", "ignore")}
                # 4xx 为业务拒绝（如改重已作废单），不重试
                if 400 <= exc.code < 500:
                    break
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                last_status, last_body = 0, {"error": str(exc)}
            with self.lock:
                self.stats["retries"] += 1
            time.sleep(min(0.5, 0.05 * (attempt + 1)))
        return last_status, last_body

    # ------------------------------------------------------------------ #
    def bootstrap(self):
        """启动前拉取当前全量封签，避免对历史作废单发起改重。"""
        status, body = self.http("GET", "/api/seals", retries=60)
        if status != 200:
            raise RuntimeError(f"无法从封签服务拉取封签清单: {status} {body}")
        with self.lock:
            for row in body["seals"]:
                self.known_seals[int(row["seal_no"])] = {
                    "steel_no": row["steel_no"],
                    "net_weight": str(row["net_weight"]),
                    "voided": bool(row["voided"]),
                }

    def active_seal_no(self) -> int | None:
        with self.lock:
            active = [no for no, info in self.known_seals.items() if not info["voided"]]
        return random.choice(active) if active else None

    def remember(self, seal: dict):
        with self.lock:
            no = int(seal["seal_no"])
            entry = {"seal_no": no, "steel_no": seal["steel_no"],
                     "net_weight": str(seal["net_weight"]), "voided": bool(seal["voided"])}
            self.known_seals[no] = dict(entry)
            # 台账只保留已确认（服务端返回 2xx）的封签，按单号覆盖更新
            self.ledger = deque((e for e in self.ledger if e["seal_no"] != no),
                                maxlen=self.ledger_max)
            self.ledger.append(entry)

    # ------------------------------------------------------------------ #
    def do_issue(self):
        steel_no = f"GP-LOAD-{self.client_id}-{random.randint(10**6, 10**7 - 1)}"
        weight = round(random.uniform(10, 50), 2)
        status, body = self.http("POST", "/api/seals/issue",
                                 {"steel_no": steel_no, "net_weight": weight})
        with self.lock:
            self.stats["issue"] += 1
            if 200 <= status < 300:
                self.stats["ok"] += 1
                self.remember(body)
            else:
                self.stats["failed"] += 1
                print(f"[load] 新签失败 status={status} body={body}")

    def do_reweigh(self):
        no = self.active_seal_no()
        if no is None:
            return self.do_query()
        weight = round(random.uniform(10, 50), 2)
        status, body = self.http("POST", "/api/seals/reweigh",
                                 {"seal_no": no, "net_weight": weight})
        with self.lock:
            self.stats["reweigh"] += 1
            if 200 <= status < 300:
                self.stats["ok"] += 1
                self.remember(body)
            else:
                self.stats["failed"] += 1
                print(f"[load] 改重失败 seal={no} status={status} body={body}")

    def do_void(self):
        no = self.active_seal_no()
        if no is None:
            return self.do_query()
        status, body = self.http("POST", "/api/seals/void", {"seal_no": no})
        with self.lock:
            self.stats["void"] += 1
            if 200 <= status < 300:
                self.stats["ok"] += 1
                self.remember(body)
            else:
                self.stats["failed"] += 1
                print(f"[load] 作废失败 seal={no} status={status} body={body}")

    def do_query(self):
        no = self.active_seal_no()
        if no is None:
            return
        status, body = self.http("GET", f"/api/seals/{no}")
        with self.lock:
            self.stats["query"] += 1
            if 200 <= status < 300:
                self.stats["ok"] += 1
            else:
                self.stats["failed"] += 1
                print(f"[load] 查单失败 seal={no} status={status} body={body}")

    def worker_loop(self, idx: int):
        rnd = random.Random(idx * 1009 + os.getpid())
        while not self.stop_all.is_set():
            if not self.running.is_set():
                time.sleep(self.poll_interval)
                continue
            pick = rnd.random()
            if pick < 0.4:
                self.do_issue()
            elif pick < 0.7:
                self.do_reweigh()
            elif pick < 0.8:
                self.do_void()
            else:
                self.do_query()
            time.sleep(self.interval)

    # ------------------------------------------------------------------ #
    def control_loop(self):
        """轮询网页侧的启停指令与阶段。"""
        while not self.stop_all.is_set():
            status, body = self.http("GET", "/admin/status", retries=3)
            if status == 200:
                control = body.get("load_control", "STOPPED")
                self.current_stage = body.get("stage", "UNKNOWN")
                if control == "RUNNING":
                    self.running.set()
                else:
                    self.running.clear()
            time.sleep(self.poll_interval)

    def report_loop(self):
        while not self.stop_all.is_set():
            time.sleep(2.0)
            with self.lock:
                stats = dict(self.stats)
                ledger = list(self.ledger)
            stats.update({"client_id": self.client_id, "stage": self.current_stage,
                          "running": self.running.is_set(), "ts": time.time()})
            self.http("POST", "/load/stats", stats, retries=2)
            self.http("POST", "/load/ledger",
                      {"client_id": self.client_id, "seals": ledger}, retries=2)

    def run(self):
        self.bootstrap()
        threads = [threading.Thread(target=self.control_loop, name="control", daemon=True),
                   threading.Thread(target=self.report_loop, name="report", daemon=True)]
        for i in range(self.threads):
            threads.append(threading.Thread(target=self.worker_loop, args=(i,),
                                            name=f"worker-{i}", daemon=True))
        for t in threads:
            t.start()
        print(f"[load:{self.client_id}] 已启动 {self.threads} 个压测工作线程，等待网页启停指令")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            self.stop_all.set()


if __name__ == "__main__":
    LoadClient().run()
