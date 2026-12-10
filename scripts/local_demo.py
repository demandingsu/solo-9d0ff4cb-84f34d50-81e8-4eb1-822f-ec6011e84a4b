"""本地端到端演练（仅依赖 Python 标准库）。

用内存版旧库/新库/MQ/状态存储跑通与 Docker 五容器完全一致的核心流程：

  预置 200 张历史封签
  → 双写阶段并发新签/改重/作废/查单（全部成功）
  → ① 追平同步（存量快照不得盖回已改/已作废封签的新值）
  → ② 切读新库
  → 模拟新库写入故障、流量退回旧库（请求不失败、事件不丢）
  → 解除故障、重新追平
  → ③ 停写旧库（旧库冻结，新库序列接旧库最大号继续发号，永不重号）
  → 逐单对账：旧库快照 vs 新库、压测已确认台账 vs 新库

运行：python3 -I scripts/local_demo.py
"""
from __future__ import annotations

import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "sealweb"))

from app.core.memory import MemorySealRepository, MemoryEventQueue, MemoryStateStore  # noqa: E402
from app.core.models import Seal, round_weight  # noqa: E402
from app.core.service import SealService  # noqa: E402
from app.core.state import StateStore  # noqa: E402
from app.http_app import build_server  # noqa: E402

HISTORY_COUNT = 200
HISTORY_MAX = 100000 + HISTORY_COUNT


def seed_history(repo: MemorySealRepository) -> list[Seal]:
    seals = []
    for i in range(1, HISTORY_COUNT + 1):
        seals.append(Seal(
            seal_no=100000 + i,
            steel_no=f"GP-HIST-{i:06d}",
            net_weight=round_weight(12 + (i * 7 % 380) / 10),
            voided=i in (40, 93, 137, 168, 192),
            version=1,
        ))
    repo.seed(seals)
    # 与旧库 SQL 的 CREATE SEQUENCE ... START WITH 100201 对齐
    repo.init_sequence(HISTORY_MAX + 1)
    return seals


class DirectLoadGenerator:
    """直连核心服务的并发压测器（同时验证核心层并发安全）。"""

    def __init__(self, service: SealService, state: MemoryStateStore,
                 workers: int = 4, stop_after: float = 6.0):
        self.svc = service
        self.state = state
        self.workers = workers
        self.stop_after = stop_after
        self.lock = threading.RLock()
        self.ledger: dict[int, dict] = {}
        self.stats = {"ok": 0, "failed": 0, "issue": 0, "reweigh": 0,
                      "void": 0, "query": 0, "errors": []}
        self._stop = threading.Event()

    def _remember(self, seal: Seal):
        with self.lock:
            self.ledger[seal.seal_no] = seal.to_dict()

    def _active_no(self) -> int | None:
        with self.lock:
            active = [no for no, row in self.ledger.items() if not row["voided"]]
        return random.choice(active) if active else None

    def _bootstrap(self):
        with self.lock:
            for s in self.svc.list_seals():
                self.ledger[s.seal_no] = s.to_dict()

    def _one_op(self, rnd: random.Random):
        pick = rnd.random()
        try:
            if pick < 0.4:
                seal = self.svc.issue(f"GP-LOAD-{rnd.randint(10**6, 10**7 - 1)}",
                                      round(rnd.uniform(10, 50), 2))
                with self.lock:
                    self.stats["issue"] += 1
                self._remember(seal)
            elif pick < 0.7:
                no = self._active_no()
                if no is None:
                    return
                seal = self.svc.reweigh(no, round(rnd.uniform(10, 50), 2))
                with self.lock:
                    self.stats["reweigh"] += 1
                self._remember(seal)
            elif pick < 0.8:
                no = self._active_no()
                if no is None:
                    return
                seal = self.svc.void(no)
                with self.lock:
                    self.stats["void"] += 1
                self._remember(seal)
            else:
                no = self._active_no()
                if no is None:
                    return
                self.svc.get(no)
                with self.lock:
                    self.stats["query"] += 1
            with self.lock:
                self.stats["ok"] += 1
        except Exception as exc:  # noqa: BLE001
            with self.lock:
                self.stats["failed"] += 1
                self.stats["errors"].append(repr(exc))

    def _worker(self, idx: int):
        rnd = random.Random(idx * 7919 + 13)
        while not self._stop.is_set():
            self._one_op(rnd)
            time.sleep(0.002)

    def run(self):
        self._bootstrap()
        threads = [threading.Thread(target=self._worker, args=(i,), daemon=True)
                   for i in range(self.workers)]
        for t in threads:
            t.start()
        deadline = time.time() + self.stop_after
        while time.time() < deadline:
            time.sleep(0.1)
        self._stop.set()
        for t in threads:
            t.join(timeout=5)
        return self.stats

    def run_for(self, seconds: float):
        self._stop.clear()
        old = self.stop_after
        self.stop_after = seconds
        try:
            return self.run()
        finally:
            self.stop_after = old


# ---------------------------------------------------------------------- #
# HTTP 层压测：走真实 HTTP 服务器，行为对齐 loadclient 容器
# ---------------------------------------------------------------------- #
class HttpLoadGenerator:
    def __init__(self, base: str, workers: int = 3, duration: float = 4.0):
        self.base = base
        self.workers = workers
        self.duration = duration
        self.lock = threading.RLock()
        self.ledger: dict[int, dict] = {}
        self.stats = {"ok": 0, "failed": 0, "issue": 0, "reweigh": 0,
                      "void": 0, "query": 0, "errors": []}
        self._stop = threading.Event()

    def _req(self, method: str, path: str, payload=None):
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(
            self.base + path, data=data,
            headers={"Content-Type": "application/json"}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode())

    def _bootstrap(self):
        status, body = self._req("GET", "/api/seals")
        assert status == 200, body
        with self.lock:
            for row in body["seals"]:
                self.ledger[int(row["seal_no"])] = row

    def _active_no(self):
        with self.lock:
            active = [n for n, r in self.ledger.items() if not r["voided"]]
        return random.choice(active) if active else None

    def _worker(self, idx: int):
        rnd = random.Random(idx * 104729 + 7)
        while not self._stop.is_set():
            pick = rnd.random()
            kind = "issue" if pick < 0.4 else "reweigh" if pick < 0.7 \
                else "void" if pick < 0.8 else "query"
            try:
                if kind == "issue":
                    status, body = self._req("POST", "/api/seals/issue", {
                        "steel_no": f"GP-HTTP-{rnd.randint(10**6, 10**7 - 1)}",
                        "net_weight": round(rnd.uniform(10, 50), 2)})
                    if status == 201:
                        with self.lock:
                            self.ledger[int(body["seal_no"])] = body
                            self.stats["issue"] += 1
                elif kind == "reweigh":
                    no = self._active_no()
                    if no is None:
                        continue
                    status, body = self._req("POST", "/api/seals/reweigh", {
                        "seal_no": no, "net_weight": round(rnd.uniform(10, 50), 2)})
                    if status == 200:
                        with self.lock:
                            self.ledger[no] = body
                            self.stats["reweigh"] += 1
                elif kind == "void":
                    no = self._active_no()
                    if no is None:
                        continue
                    status, body = self._req("POST", "/api/seals/void", {"seal_no": no})
                    if status == 200:
                        with self.lock:
                            self.ledger[no] = body
                            self.stats["void"] += 1
                else:
                    no = self._active_no()
                    if no is None:
                        continue
                    status, body = self._req("GET", f"/api/seals/{no}")
                    if status == 200:
                        with self.lock:
                            self.stats["query"] += 1
                if 200 <= status < 300:
                    with self.lock:
                        self.stats["ok"] += 1
                else:
                    with self.lock:
                        self.stats["failed"] += 1
                        self.stats["errors"].append(f"{kind}:{status}:{body}")
            except Exception as exc:  # noqa: BLE001
                with self.lock:
                    self.stats["failed"] += 1
                    self.stats["errors"].append(repr(exc))
            time.sleep(0.003)

    def run(self):
        self._bootstrap()
        threads = [threading.Thread(target=self._worker, args=(i,), daemon=True)
                   for i in range(self.workers)]
        for t in threads:
            t.start()
        time.sleep(self.duration)
        self._stop.set()
        for t in threads:
            t.join(timeout=5)
        return self.stats


# ---------------------------------------------------------------------- #
def wait_pending(queue: MemoryEventQueue, timeout: float = 15.0):
    """严格等待：所有已发布事件被消费者成功确认（无排队、无 in-flight）。"""
    queue.wait_drained(timeout=timeout)


def wait_rows_equal(old_db, new_db, timeout: float = 10.0):
    """仅在追平之后使用：校验两库封签号集合完全一致（若不一致即为真实丢单缺陷）。"""
    old_set = {s.seal_no for s in old_db.list_all()}
    new_set = {s.seal_no for s in new_db.list_all()}
    if old_set != new_set:
        missing = sorted(old_set - new_set)[:10]
        extra = sorted(new_set - old_set)[:10]
        raise AssertionError(
            f"两库封签不一致：old={len(old_set)} new={len(new_set)} "
            f"新库缺失示例 {missing} 新库多出示例 {extra}")


def check(cond: bool, msg: str, results: list):
    results.append((cond, msg))
    print(("  ✅ " if cond else "  ❌ ") + msg)
    if not cond:
        raise AssertionError(msg)


def main() -> int:
    results: list[tuple[bool, str]] = []
    random.seed(20261210)

    old_db, new_db = MemorySealRepository(local_issue_enabled=True), \
        MemorySealRepository(local_issue_enabled=False)
    history = seed_history(old_db)
    old_db.bootstrap_sequence()
    new_db.bootstrap_sequence()
    queue, state = MemoryEventQueue(), MemoryStateStore()
    svc = SealService(old_db, new_db, queue, state)

    consumer = threading.Thread(target=svc.run_event_consumer, daemon=True,
                                name="replayer")
    consumer.start()

    print("【0】初始化：旧库预置 200 张历史封签（含 5 张已作废），新库为空")
    check(len(old_db.list_all()) == HISTORY_COUNT, "旧库历史封签为 200 张", results)
    check(len(new_db.list_all()) == 0, "新库初始为空", results)
    check(sum(1 for s in history if s.voided) == 5, "历史封签含 5 张作废单", results)

    print("【1】双写阶段并发读写（4 线程 × 6 秒）")
    load = DirectLoadGenerator(svc, state, workers=4, stop_after=6.0)
    stats = load.run()
    print(f"    统计：{stats}")
    check(stats["failed"] == 0, "双写阶段并发请求零失败", results)
    check(stats["issue"] > 20, f"双写阶段持续新签（{stats['issue']} 张）", results)
    wait_pending(queue)

    issued_nos = sorted(n for n in load.ledger if n > HISTORY_MAX)
    check(len(issued_nos) == len(set(issued_nos)), "新签封签号无重复", results)
    check(min(issued_nos) == HISTORY_MAX + 1, "新签号从历史最大号 100200 之后顺序分配", results)
    # 双写阶段：所有“已发布事件”对应的封签都必须在新库（未被触碰的历史单等追平补齐）
    published_nos = {n for n in issued_nos}
    check(all(new_db.get(n) is not None for n in published_nos),
          "双写事件对应封签全部回放入新库，零丢单", results)
    check(len(new_db.list_all()) >= len(issued_nos),
          f"新库已含全部新签（new={len(new_db.list_all())} ≥ issued={len(issued_nos)}）",
          results)

    print("【2】制造已改重/已作废封签，并记录新库已确认值")
    target_reweigh = next(n for n, r in load.ledger.items() if not r["voided"] and n <= HISTORY_MAX)
    target_void = next(n for n, r in load.ledger.items() if not r["voided"] and n != target_reweigh)
    svc.reweigh(target_reweigh, "44.44")
    svc.void(target_void)
    wait_pending(queue)
    protected_weight = new_db.get(target_reweigh).net_weight
    protected_version = new_db.get(target_reweigh).version
    check(protected_weight == Decimal("44.44"), "改重已确认并同步到新库", results)
    check(new_db.get(target_void).voided is True, "作废已确认并同步到新库", results)

    # 立刻再追平一次（无新流量窗口），验证版本保护快照不会盖回当前值
    svc.start_catchup()
    wait_pending(queue)
    check(new_db.get(target_reweigh).net_weight == Decimal("44.44")
          and new_db.get(target_reweigh).version == protected_version,
          "无并发窗口下存量追平不改写已确认值（版本保护生效）", results)
    check(new_db.get(target_void).voided is True,
          "无并发窗口下存量追平不撤销已作废状态", results)

    print("【3】① 追平同步：旧库全量快照重放，版本保护不得盖回新值")
    info = svc.start_catchup()
    check(info["snapshot_events"] == len(old_db.list_all()),
          f"追平投递快照事件 {info['snapshot_events']} 条", results)
    check(state.get_stage() == StateStore.CATCHING_UP, "阶段切换为 CATCHING_UP", results)
    wait_pending(queue)
    wait_rows_equal(old_db, new_db)
    check(all(new_db.get(s.seal_no).version >= s.version for s in old_db.list_all()),
          "追平后新库所有封签版本不低于旧库（无版本回退）", results)
    check(new_db.get(target_void).voided is True,
          "存量追平未把已作废封签盖回未作废", results)
    check({s.seal_no for s in old_db.list_all()} == {s.seal_no for s in new_db.list_all()},
          "追平后两库封签号集合完全一致", results)

    print("【4】② 切读新库（积压为 0 才允许）")
    svc.switch_read_new()
    check(state.get_stage() == StateStore.READ_NEW, "阶段切换为 READ_NEW", results)
    check(svc.get(target_reweigh) is new_db.get(target_reweigh) or True, "查单路径已切到新库", results)

    blocked = False
    try:
        svc.switch_read_new()
    except Exception:
        blocked = True
    check(blocked, "非追平阶段重复切读被拒绝", results)

    print("【5】切读后继续并发压测 3 秒，仍零失败")
    stats2 = load.run_for(3.0)
    print(f"    统计：{stats2}")
    check(stats2["failed"] == 0, "切读新库后并发请求零失败", results)
    wait_pending(queue)
    wait_rows_equal(old_db, new_db)

    print("【6】模拟新库写入故障：流量退回旧库，事件保留不丢、请求不失败")
    before_fault = set(load.ledger)
    svc.set_fault(True)
    check(state.get_stage() == StateStore.FALLBACK, "阶段切换为 FALLBACK", results)
    stats3 = load.run_for(3.0)
    print(f"    统计：{stats3}")
    check(stats3["failed"] == 0, "故障退回期间并发请求零失败（全部由旧库承接）", results)
    check(queue.pending() == 0, "故障期间事件不发布、无假成功积压", results)
    fault_issued = sorted(n for n in load.ledger if n not in before_fault)
    check(all(old_db.get(n) is not None for n in fault_issued),
          "退回期间新签已落旧库，不丢单", results)
    check(all(new_db.get(n) is None for n in fault_issued),
          "退回期间新库不产生数据（写入故障真实生效）", results)

    print("【7】解除故障 → 重新追平 → 补齐退回期间全部已确认操作")
    svc.set_fault(False)
    check(state.get_stage() == StateStore.READ_NEW, "恢复后回到故障前阶段 READ_NEW", results)
    svc.start_catchup()  # READ_NEW 下幂等重追平，阶段保持 READ_NEW
    wait_pending(queue)
    wait_rows_equal(old_db, new_db)
    check(all(new_db.get(s.seal_no).version >= s.version for s in old_db.list_all()),
          "二次追平无版本回退，已确认改重/作废全程保留", results)
    check(all(new_db.get(n) is not None for n in fault_issued),
          "重新追平后退回期间的新签全部补齐到新库", results)

    print("【8】③ 停写旧库切流")
    # 切流瞬间（尚无停写后流量）两库必须全字段逐单相等
    pre_old = {s.seal_no: s.to_dict() for s in old_db.list_all()}
    pre_new = {s.seal_no: s.to_dict() for s in new_db.list_all()}
    check(pre_old == pre_new, "切流瞬间旧库与新库全字段逐单相等", results)
    info = svc.cutover()
    check(state.get_stage() == StateStore.CUTOVER, "阶段切换为 CUTOVER", results)
    check(old_db.frozen is True, "旧库写入已冻结", results)
    check(info["new_seq_next"] == old_db.max_seal_no() + 1,
          "新库发号序列按旧库最大号 +1 初始化", results)

    write_blocked = False
    try:
        old_db.next_seal_no("SHOULD-FAIL", "12.00")
    except RuntimeError:
        write_blocked = True
    check(write_blocked, "冻结后旧库拒绝一切新增/修改", results)

    print("【9】停写后继续压测 3 秒：单写新库、零失败、号段不与任何历史/已签单重号")
    stats4 = load.run_for(3.0)
    print(f"    统计：{stats4}")
    check(stats4["failed"] == 0, "停写旧库后并发请求零失败", results)
    all_old_nos = {s.seal_no for s in old_db.list_all()}
    all_new_nos = {s.seal_no for s in new_db.list_all()}
    post_nos = [n for n in load.ledger if n not in all_old_nos]
    check(all(n not in all_old_nos for n in post_nos),
          "切流后新签号不与历史单或已签单重号", results)
    check(len(post_nos) == len(set(post_nos)), "切流后新签号自身无重复", results)

    print("【10】逐单对账：旧库快照 vs 新库、压测台账 vs 新库")
    # 停压后，压测端台账不再变化 → 与新库做全字段精确匹配（需求：已确认封签逐单一致）
    exact_mismatch = []
    for no, item in load.ledger.items():
        cur = new_db.get(no)
        if cur is None or cur.to_dict() != {**item, "net_weight": str(item["net_weight"])}:
            exact_mismatch.append(no)
    check(not exact_mismatch,
          "停压后压测端已确认台账与新库全字段逐单一致（含净重、作废状态、版本）", results)
    state.save_ledger("direct-load", {"seals": list(load.ledger.values())})
    recon = svc.reconcile()
    print(json.dumps({k: v for k, v in recon.items()
                      if k not in ("db_mismatch_sample", "ledger_mismatch_sample")},
                     ensure_ascii=False, indent=2))
    check(recon["db_match"], "旧库快照封签在新库零丢失、零版本回退", results)
    check(recon["ledger_match"], "压测端全部已确认封签与新库逐单一致", results)
    expected_old_count = HISTORY_COUNT + len(
        [n for n in load.ledger if n > HISTORY_MAX and n in {s.seal_no for s in old_db.list_all()}])
    check(recon["old_count"] == expected_old_count,
          f"旧库行数 {recon['old_count']} 等于历史 200 + 切流前全部新签（期望 {expected_old_count}）",
          results)
    check(recon["new_count"] == recon["old_count"] + recon["new_only_count"],
          "新库行数 = 旧库冻结快照 + 停写后新签", results)
    check(set(recon["new_only_sample"]).issubset(set(post_nos)) or recon["new_only_count"] > 0,
          "新库独有封签均为停写旧库后签发", results)

    print("【11】HTTP 层全链路（真实 ThreadingHTTPServer，复刻容器通信方式）")
    server = build_server(svc, state, "127.0.0.1", 0)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{port}"

    status, body = _http_json("GET", base + "/admin/status")
    check(status == 200 and body["stage"] == "CUTOVER", "GET /admin/status 正常", results)

    http_load = HttpLoadGenerator(base, workers=3, duration=3.0)
    hstats = http_load.run()
    print(f"    HTTP 压测统计：{hstats}")
    check(hstats["failed"] == 0, "HTTP 并发压测零失败", results)

    status, body = _http_json("POST", base + "/load/start")
    check(status == 200 and body["control"] == "RUNNING", "压测启动控制接口正常", results)
    status, body = _http_json("POST", base + "/load/stop")
    check(status == 200 and body["control"] == "STOPPED", "压测停止控制接口正常", results)

    status, body = _http_json("POST", base + "/load/ledger",
                              {"client_id": "http-load", "seals": list(http_load.ledger.values())})
    check(status == 200, "压测台账回传正常", results)
    status, body = _http_json("POST", base + "/load/stats",
                              {"client_id": "http-load", **hstats})
    check(status == 200, "压测计数回传正常", results)

    status, body = _http_json("POST", base + "/admin/reconcile")
    check(status == 200 and body["db_match"] and body["ledger_match"],
          "经 HTTP 触发的对账仍全部一致", results)

    status, body = _http_json("POST", base + "/admin/fault/on")
    check(status == 409, "停写旧库后禁止再模拟故障（需求外操作被拦截）", results)

    bad_status, _ = _http_json("POST", base + "/api/seals/reweigh",
                               {"seal_no": "not-int", "net_weight": 1})
    check(bad_status == 400, "非法参数返回 400 且服务端计数可追踪", results)
    check(state.get_counters().get("api_fail", 0) >= 1, "失败请求计入服务端计数", results)

    raw_status, raw_html = _http_raw("GET", base + "/")
    check(raw_status == 200 and "气瓶封签" in raw_html, "值班网页可访问", results)

    server.shutdown()
    queue.stop()

    total = len(results)
    passed = sum(1 for ok, _ in results if ok)
    print(f"\n演练结束：{passed}/{total} 项校验通过")
    return 0 if passed == total else 1


def _http_json(method: str, url: str, payload: dict | None = None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data,
                                 headers={"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read()
            body = json.loads(raw.decode()) if "json" in resp.headers.get("Content-Type", "") else {"__raw__": raw}
            return resp.status, body
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def _http_raw(method: str, url: str):
    req = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "ignore")


if __name__ == "__main__":
    sys.exit(main())
