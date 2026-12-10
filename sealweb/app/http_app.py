"""封签服务 HTTP 层（标准库 http.server，线程化）。

业务 API（压测端使用，失败自动计入服务端计数）：
  POST /api/seals/issue          新签
  POST /api/seals/reweigh        按号复秤改重
  POST /api/seals/void           作废
  GET  /api/seals/<封签号>       查单
  GET  /api/seals                全量清单

值班员 API：
  POST /admin/catchup            追平同步
  POST /admin/read-new           切读新库
  POST /admin/cutover            停写旧库
  POST /admin/fault/on|off       模拟/解除新库写入故障
  POST /admin/reconcile          对账
  GET  /admin/status             阶段、队列积压、成败计数、压测统计、最近对账

压测客户端控制与回传：
  POST /load/start|stop
  GET  /load/control
  POST /load/stats               压测端请求成败数
  POST /load/ledger              压测端已确认台账
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from .core.service import SealService, ServiceError
from .core.state import StateStore

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class SealHttpHandler(BaseHTTPRequestHandler):
    service: SealService = None          # 由 main 注入（类属性）
    state: StateStore = None

    def log_message(self, fmt, *args):    # 压测下静默常规访问日志
        pass

    # ------------------------------------------------------------------ #
    def do_GET(self):
        path = urlparse(self.path).path
        try:
            if path == "/api/seals":
                rows = [s.to_dict() for s in self.service.list_seals()]
                return self._json(200, {"seals": rows})
            if path.startswith("/api/seals/"):
                seal_no = self._parse_int(path.rsplit("/", 1)[-1], "封签号")
                seal = self.service.get(seal_no)
                if seal is None:
                    return self._fail(404, f"封签 {seal_no} 不存在")
                return self._json(200, seal.to_dict())
            if path == "/admin/status":
                return self._json(200, self._status_payload())
            if path == "/load/control":
                return self._json(200, {"control": self.state.get_load_control()})
            if path in ("/", "/index.html"):
                return self._static("index.html", "text/html; charset=utf-8")
            if path == "/app.js":
                return self._static("app.js", "application/javascript; charset=utf-8")
            if path == "/styles.css":
                return self._static("styles.css", "text/css; charset=utf-8")
            self._fail(404, "路径不存在")
        except ServiceError as exc:
            self._count_api_fail(path, exc.status)
            self._fail(exc.status, exc.message)
        except Exception as exc:  # noqa: BLE001
            self._count_api_fail(path, 500)
            self._fail(500, f"服务器内部错误: {exc}")

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            if path == "/api/seals/issue":
                body = self._body()
                steel_no = str(body.get("steel_no", "")).strip()
                if not steel_no:
                    return self._fail(400, "steel_no 必填")
                seal = self.service.issue(steel_no, body.get("net_weight", 15))
                self.state.incr_counter("issue_ok")
                return self._json(201, seal.to_dict())

            if path == "/api/seals/reweigh":
                body = self._body()
                seal_no = self._parse_int(body.get("seal_no"), "封签号")
                seal = self.service.reweigh(seal_no, body.get("net_weight", 15))
                self.state.incr_counter("reweigh_ok")
                return self._json(200, seal.to_dict())

            if path == "/api/seals/void":
                body = self._body()
                seal_no = self._parse_int(body.get("seal_no"), "封签号")
                seal = self.service.void(seal_no)
                self.state.incr_counter("void_ok")
                return self._json(200, seal.to_dict())

            if path == "/admin/catchup":
                return self._json(200, self.service.start_catchup())
            if path == "/admin/read-new":
                return self._json(200, self.service.switch_read_new())
            if path == "/admin/cutover":
                return self._json(200, self.service.cutover())
            if path == "/admin/fault/on":
                return self._json(200, self.service.set_fault(True))
            if path == "/admin/fault/off":
                return self._json(200, self.service.set_fault(False))
            if path == "/admin/reconcile":
                return self._json(200, self.service.reconcile())

            if path == "/load/start":
                self.state.set_load_control(StateStore.LOAD_RUNNING)
                return self._json(200, {"control": StateStore.LOAD_RUNNING})
            if path == "/load/stop":
                self.state.set_load_control(StateStore.LOAD_STOPPED)
                return self._json(200, {"control": StateStore.LOAD_STOPPED})
            if path == "/load/stats":
                body = self._body()
                cid = str(body.get("client_id", "load-1"))
                self.state.save_load_stats(cid, body)
                return self._json(200, {"saved": True})
            if path == "/load/ledger":
                body = self._body()
                cid = str(body.get("client_id", "load-1"))
                self.state.save_ledger(cid, body)
                return self._json(200, {"saved": True})

            self._fail(404, "路径不存在")
        except ServiceError as exc:
            self._count_api_fail(path, exc.status)
            self._fail(exc.status, exc.message)
        except Exception as exc:  # noqa: BLE001
            self._count_api_fail(path, 500)
            self._fail(500, f"服务器内部错误: {exc}")

    def _count_api_fail(self, path: str, status: int):
        if path.startswith("/api/") and status >= 400:
            self.state.incr_counter("api_fail")

    # ------------------------------------------------------------------ #
    def _status_payload(self) -> dict:
        svc, st = self.service, self.state
        return {
            "stage": st.get_stage(),
            "fault": st.get_fault(),
            "load_control": st.get_load_control(),
            "queue_pending": svc.queue.pending(),
            "old_frozen": getattr(svc.old, "frozen", False),
            "counters": st.get_counters(),
            "load_stats": st.list_load_stats(),
            "reconcile": st.get_reconcile(),
        }

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            raise ServiceError(400, "请求体不是合法 JSON")
        if not isinstance(data, dict):
            raise ServiceError(400, "请求体必须是 JSON 对象")
        return data

    def _json(self, status: int, payload: dict):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _fail(self, status: int, message: str):
        self._json(status, {"error": message, "status": status})

    def _static(self, name: str, content_type: str):
        target = (STATIC_DIR / name).resolve()
        if not str(target).startswith(str(STATIC_DIR)) or not target.is_file():
            return self._fail(404, "静态资源不存在")
        data = target.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    @staticmethod
    def _parse_int(value, label: str) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            raise ServiceError(400, f"{label}必须是整数")


def build_server(service: SealService, state: StateStore, host: str, port: int) -> ThreadingHTTPServer:
    handler = SealHttpHandler
    handler.service = service
    handler.state = state
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
    return server
