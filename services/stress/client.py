#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
并发压测端（独立容器）。

  * 多线程并发混跑：建卷 / 调容 / 绑定 / 解绑 / 删除（删除后容量复用、
    卷号只增不复用）/ 同号重送（幂等自检）/ 同号改参冲突探测；
  * 所有写请求发往网页工作台（换库对压测端透明），请求号全局唯一；
  * 网络抖动时用同一请求号重试（正是幂等设计的用途），并统计重试；
  * 内置报告 HTTP 服务：
      GET  /health         存活探测
      GET  /api/summary   统计摘要（工作台页面轮询）
      GET  /api/report     全部“已确认回执”记录（工作台核对用）
      POST /api/control    {"action":"stop"} 优雅停止压测
  * 运行 DURATION_SEC 秒后自动停止负载（报告服务继续保留，供核对）。

仅使用 Python 标准库。
"""

import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

WORKBENCH_URL = os.environ.get("WORKBENCH_URL", "http://workbench:8080").rstrip("/")
REPORT_HOST = os.environ.get("REPORT_HOST", "0.0.0.0")
REPORT_PORT = int(os.environ.get("REPORT_PORT", "9090"))
WORKERS = int(os.environ.get("WORKERS", "12"))
DURATION_SEC = int(os.environ.get("DURATION_SEC", "600"))
RUN_ID = os.environ.get("RUN_ID", "").strip() or f"run-{int(time.time())}-{uuid.uuid4().hex[:8]}"

DEFAULT_POOLS = ["pool-ssd", "pool-hdd", "pool-nvme"]


def load_pools():
    raw = os.environ.get("STRESS_POOLS", "").strip()
    if not raw:
        return DEFAULT_POOLS
    try:
        pools = json.loads(raw)
        return [str(p) for p in pools]
    except Exception:
        return DEFAULT_POOLS


POOLS = load_pools()

STOP_EVENT = threading.Event()
REPORT_LOCK = threading.Lock()

# 访问工作台走容器内网/本机，绕过环境代理
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def new_stats():
    return {
        "sends": 0, "ok": 0, "business_reject": 0, "server_error": 0,
        "transport_error_final": 0, "retries": 0,
        "by_op": {}, "by_code": {},
        "resend_sent": 0, "resend_ok": 0, "resend_mismatch": 0,
        "conflict_probes": 0, "conflict_expected": 0,
        # 多卷批事务
        "batch_sent": 0, "batch_ok": 0, "batch_reject": 0,
        "batch_resend_sent": 0, "batch_resend_ok": 0,
        "batch_resend_mismatch": 0,
        "batch_conflict_probes": 0, "batch_conflict_expected": 0,
    }


REPORT = {
    "run_id": RUN_ID,
    "started_at": time.time(),
    "duration_sec": DURATION_SEC,
    "workers": WORKERS,
    "pools": POOLS,
    "running": True,
    "stop_requested": False,
    "stats": new_stats(),
    "records": [],
}


def bump(key, n=1):
    with REPORT_LOCK:
        REPORT["stats"][key] = REPORT["stats"].get(key, 0) + n


def bump_dict(table, key):
    with REPORT_LOCK:
        d = REPORT["stats"][table]
        d[key] = d.get(key, 0) + 1


def add_record(rec):
    with REPORT_LOCK:
        REPORT["records"].append(rec)


# --------------------------------------------------------------------------- #
# HTTP 发送（带同号重试）
# --------------------------------------------------------------------------- #

def send_path(path, body, max_attempts=3, timeout=20):
    """向工作台某路径 POST JSON（带同号重试）。返回 (status, resp_obj, attempts)。
    传输层彻底失败时 status=0。重试使用同一请求体/请求号，幂等兜底。"""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    last_status = 0
    last_resp = None
    for attempt in range(1, max_attempts + 1):
        req = urllib.request.Request(
            WORKBENCH_URL + path, data=data, method="POST",
            headers={"Content-Type": "application/json; charset=utf-8",
                     "Accept": "application/json"})
        try:
            with OPENER.open(req, timeout=timeout) as resp:
                text = resp.read().decode("utf-8")
                status = resp.status
                try:
                    obj = json.loads(text)
                except Exception:
                    obj = {"_raw": text}
                return status, obj, attempt
        except urllib.error.HTTPError as exc:
            text = exc.read().decode("utf-8", errors="replace")
            try:
                obj = json.loads(text)
            except Exception:
                obj = {"_raw": text}
            return exc.code, obj, attempt  # 业务/引擎回执，不重试
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_status = 0
            last_resp = {"_transport_error": str(exc)}
            if attempt < max_attempts:
                bump("retries")
                time.sleep(min(0.2 * attempt, 1.0))
    return last_status, last_resp, max_attempts


def send_write(body, max_attempts=3, timeout=20):
    return send_path("/api/write", body, max_attempts=max_attempts, timeout=timeout)


def send_batch(body, max_attempts=3, timeout=30):
    return send_path("/api/batch", body, max_attempts=max_attempts, timeout=timeout)


def get_json(path, timeout=10):
    with OPENER.open(WORKBENCH_URL + path, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def outcome_code(status, resp):
    if status == 0:
        return "TRANSPORT_ERROR"
    if isinstance(resp, dict):
        if resp.get("ok"):
            return "OK"
        return ((resp.get("error") or {}).get("code") or "ERROR")
    return f"HTTP_{status}"


# --------------------------------------------------------------------------- #
# Worker
# --------------------------------------------------------------------------- #

class Worker(threading.Thread):
    def __init__(self, wid):
        super().__init__(name=f"stress-w{wid}", daemon=True)
        self.wid = wid
        self.counter = 0
        self.board = {}   # volume_id -> {pool, size, ver, host}
        self.history = []  # [(body, status, resp)] 可用于重送/冲突探测
        self.batch_history = []  # [(body, status, resp)] 已成功批事务，供批重送/冲突
        self.rng = random.Random(0x5EED + wid * 7919 + int(time.time()) % 100000)

    def rid(self):
        self.counter += 1
        return f"{RUN_ID}-w{self.wid}-{self.counter:06d}"

    def brid(self):
        self.counter += 1
        return f"{RUN_ID}-w{self.wid}-batch-{self.counter:06d}"

    def record(self, kind, body, status, resp):
        code = outcome_code(status, resp)
        rec = {
            "rid": body.get("request_id"),
            "kind": kind,
            "op": body.get("op"),
            "req": body,
            "status": status,
            "code": code,
            "resp": resp,
            "ts": round(time.time() - REPORT["started_at"], 3),
            "worker": self.wid,
        }
        add_record(rec)
        bump("sends")
        bump_dict("by_op", str(body.get("op")))
        bump_dict("by_code", code)
        if status == 0:
            bump("transport_error_final")
        elif 200 <= status < 300 and isinstance(resp, dict) and resp.get("ok"):
            bump("ok")
        elif 500 <= status < 600:
            bump("server_error")
        else:
            bump("business_reject")
        return code

    def do_create(self):
        pool = self.rng.choices(POOLS, weights=[3, 2, 2], k=1)[0]
        size = self.rng.choice([32, 64, 64, 128, 128, 256, 256, 512])
        body = {"request_id": self.rid(), "op": "create",
                "pool": pool, "size_mib": size}
        status, resp, _ = send_write(body)
        code = self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vid = r["volume_id"]
            self.board[vid] = {"pool": r["pool"], "size": r["size_mib"],
                               "ver": r["version"], "host": None}
            self.history.append((body, status, resp))
        else:
            # 业务拒绝（如超池余量不占号）同样是有效回执，可重送验证
            self.history.append((body, status, resp))

    def do_resize(self):
        vol = self.rng.choice(list(self.board.values()))
        cur = vol["size"]
        delta = self.rng.choice([-64, -32, -16, 16, 32, 64, 128])
        new_size = max(32, min(2048, cur + delta))
        if new_size == cur:
            new_size = min(2048, cur + self.rng.choice([32, 64]))
        body = {"request_id": self.rid(), "op": "resize",
                "volume_id": self._vid_of(vol), "version": vol["ver"],
                "size_mib": new_size}
        status, resp, _ = send_write(body)
        code = self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["size"] = r["size_mib"]
            vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif code == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def _vid_of(self, vol):
        for vid, v in self.board.items():
            if v is vol:
                return vid
        return None

    def sync(self, vol):
        try:
            data = get_json("/api/volumes?include_deleted=1")
            for v in data.get("volumes", []):
                if v["id"] == self._vid_of(vol):
                    if v.get("deleted"):
                        self.board.pop(v["id"], None)
                    else:
                        vol.update({"size": v["size_mib"], "ver": v["version"],
                                    "host": v["host"]})
                    return
        except Exception:
            pass

    def do_bind(self):
        unbound = [v for v in self.board.values() if v["host"] is None]
        if not unbound:
            self.do_create(); return
        vol = self.rng.choice(unbound)
        vid = self._vid_of(vol)
        host = f"host-w{self.wid}-v{vid}"
        body = {"request_id": self.rid(), "op": "bind",
                "volume_id": vid, "version": vol["ver"], "host": host}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["host"] = r["host"]; vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_unbind(self):
        bound = [v for v in self.board.values() if v["host"] is not None]
        if not bound:
            self.do_create(); return
        vol = self.rng.choice(bound)
        vid = self._vid_of(vol)
        body = {"request_id": self.rid(), "op": "unbind",
                "volume_id": vid, "version": vol["ver"]}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            r = resp["receipt"]
            vol["host"] = None; vol["ver"] = r["version"]
            self.history.append((body, status, resp))
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_delete(self):
        unbound = [v for v in self.board.values() if v["host"] is None]
        if not unbound:
            self.do_unbind(); return
        vol = self.rng.choice(unbound)
        vid = self._vid_of(vol)
        body = {"request_id": self.rid(), "op": "delete",
                "volume_id": vid, "version": vol["ver"]}
        status, resp, _ = send_write(body)
        self.record("op", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            self.board.pop(vid, None)  # 容量已退回，卷号不复用
        elif outcome_code(status, resp) == "VERSION_CONFLICT":
            self.sync(vol)
        else:
            self.history.append((body, status, resp))

    def do_resend(self):
        if not self.history:
            self.do_create(); return
        body, orig_status, orig_resp = self.rng.choice(self.history)
        status, resp, _ = send_write(body)  # 原样重送：同号同参
        self.record("resend", body, status, resp)
        bump("resend_sent")
        if status == orig_status and resp == orig_resp:
            bump("resend_ok")
        else:
            bump("resend_mismatch")
            add_record({"rid": body.get("request_id"), "kind": "resend_mismatch",
                        "op": body.get("op"), "req": body,
                        "status": status, "code": "RESEND_MISMATCH",
                        "resp": resp, "orig_status": orig_status,
                        "orig_resp": orig_resp,
                        "ts": round(time.time() - REPORT["started_at"], 3),
                        "worker": self.wid})

    def do_conflict_probe(self):
        if not self.history:
            self.do_create(); return
        body, _, _ = self.rng.choice(self.history)
        mutated = json.loads(json.dumps(body))
        op = mutated.get("op")
        if op == "create":
            mutated["size_mib"] = int(mutated.get("size_mib", 64)) + 64
        elif op == "resize":
            mutated["size_mib"] = int(mutated.get("size_mib", 64)) + 32
        elif op == "bind":
            mutated["host"] = str(mutated.get("host", "host")) + "-alt"
        else:  # unbind / delete
            mutated["version"] = int(mutated.get("version", 1)) + 1
        status, resp, _ = send_write(mutated)
        code = self.record("conflict_probe", mutated, status, resp)
        bump("conflict_probes")
        if status == 409 and code == "REQUEST_CONFLICT":
            bump("conflict_expected")

    # ---------------- 多卷批事务 ---------------- #

    def record_batch(self, kind, body, status, resp):
        """批事务回执同样进入报告记录，供 /api/verify 含批事务核对。"""
        code = self.record(kind, body, status, resp)
        bump("batch_sent")
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            bump("batch_ok")
        elif status == 0:
            pass  # 传输失败已在 record 中计 transport_error_final
        else:
            bump("batch_reject")
        return code

    def do_batch_chain(self):
        """
        一个批内完成 建卷 -> 缩容（必不超余量）-> 绑定 -> 解绑 -> 删除，
        后步全部用 $ref 承接前步回执的卷号/版号，验证链式新状态。
        若首步建卷因池满被拒，整批原子失败（步号=1），同样是有效回执。
        """
        pool = self.rng.choices(POOLS, weights=[3, 2, 2], k=1)[0]
        create_size = self.rng.choice([32, 64, 64, 128, 256])
        shrink = max(16, create_size // 2)  # 缩容永远允许
        bid = self.brid()
        tag = f"{int(time.time() * 1000) % 1000000}"
        body = {
            "request_id": bid, "op": "batch",
            "steps": [
                {"op": "create", "pool": pool, "size_mib": create_size},
                {"op": "resize",
                 "volume_id": {"$ref": "0.volume_id"},
                 "version": {"$ref": "0.version"},
                 "size_mib": shrink},
                {"op": "bind",
                 "volume_id": {"$ref": "0.volume_id"},
                 "version": {"$ref": "1.version"},
                 "host": f"batch-w{self.wid}-{tag}"},
                {"op": "unbind",
                 "volume_id": {"$ref": "0.volume_id"},
                 "version": {"$ref": "2.version"}},
                {"op": "delete",
                 "volume_id": {"$ref": "0.volume_id"},
                 "version": {"$ref": "3.version"}},
            ],
        }
        status, resp, _ = send_batch(body)
        code = self.record_batch("batch", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            self.batch_history.append((body, status, resp))
        # 失败批不落库、不占号；无需同步 self.board（链上卷本就不纳入自持板）
        return code

    def do_batch_switch(self):
        """
        主机切换联动多块（尽量跨池）LUN：一个原子批内把自持板上的
        至多两块卷先解绑（若已绑）再改绑到同一台新主机。
        版本号取自 worker 自持板（这些卷只有本 worker 操作）。
        """
        if len(self.board) < 2:
            self.do_batch_chain()
            return
        vols = list(self.board.values())
        # 尽量挑不同池的两块，体现跨池联动
        by_pool = {}
        for v in vols:
            by_pool.setdefault(v["pool"], []).append(v)
        chosen = []
        for pool_v in by_pool.values():
            chosen.append(self.rng.choice(pool_v))
            if len(chosen) == 2:
                break
        while len(chosen) < 2:
            chosen.append(self.rng.choice(vols))
        host = f"switch-w{self.wid}-{int(time.time() * 1000) % 1000000}"
        steps = []
        touched = []
        for vol in chosen[:2]:
            vid = self._vid_of(vol)
            ver = vol["ver"]
            touched.append((vid, vol))
            if vol["host"] is not None:
                steps.append({"op": "unbind", "volume_id": vid, "version": ver})
                ver += 1  # 解绑成功后版号 +1
            steps.append({"op": "bind", "volume_id": vid, "version": ver,
                          "host": host})
        bid = self.brid()
        body = {"request_id": bid, "op": "batch", "steps": steps}
        status, resp, _ = send_batch(body)
        self.record_batch("batch", body, status, resp)
        if status == 200 and isinstance(resp, dict) and resp.get("ok"):
            self.batch_history.append((body, status, resp))
            for vid, vol in touched:
                self.sync(vol)  # 以库内回执后的最新版号/主机回填自持板

    def do_batch_resend(self):
        if not self.batch_history:
            self.do_batch_chain()
            return
        body, orig_status, orig_resp = self.rng.choice(self.batch_history)
        status, resp, _ = send_batch(body)  # 同批号同参：应返首次批回执
        self.record("batch_resend", body, status, resp)
        bump("batch_resend_sent")
        if status == orig_status and resp == orig_resp:
            bump("batch_resend_ok")
        else:
            bump("batch_resend_mismatch")
            add_record({"rid": body.get("request_id"),
                        "kind": "batch_resend_mismatch", "op": "batch",
                        "req": body, "status": status,
                        "code": "BATCH_RESEND_MISMATCH", "resp": resp,
                        "orig_status": orig_status, "orig_resp": orig_resp,
                        "ts": round(time.time() - REPORT["started_at"], 3),
                        "worker": self.wid})

    def do_batch_conflict_probe(self):
        if not self.batch_history:
            self.do_batch_chain()
            return
        body, _, _ = self.rng.choice(self.batch_history)
        mutated = json.loads(json.dumps(body))
        # 同批号改参（给首步加探测字段）：必须在执行前被 REQUEST_CONFLICT 拒绝
        if mutated.get("steps"):
            mutated["steps"][0]["_conflict_probe"] = \
                int(mutated["steps"][0].get("size_mib", 1)) + 1
        status, resp, _ = send_batch(mutated)
        self.record("batch_conflict", mutated, status, resp)
        bump("batch_conflict_probes")
        code = outcome_code(status, resp)
        if status == 409 and code == "REQUEST_CONFLICT":
            bump("batch_conflict_expected")

    def run(self):
        # 启动错峰，避免所有线程同一瞬间完全同构
        time.sleep(self.rng.uniform(0, 0.5))
        while not STOP_EVENT.is_set():
            try:
                choices = ["create"] * 4
                if self.board:
                    choices += ["resize"] * 3
                    unbound = [v for v in self.board.values()
                               if v["host"] is None]
                    bound = [v for v in self.board.values()
                             if v["host"] is not None]
                    if unbound:
                        choices += ["bind"] * 3 + ["delete"] * 2
                    if bound:
                        choices += ["unbind"] * 2
                choices += ["resend"] * 2 + ["conflict"] * 1
                # 多卷批事务：链式全生命周期高频；跨池主机切换依赖自持卷板；
                # 有成功批历史后加入批重送与批改参冲突探测
                choices += ["batch_chain"] * 2
                if self.board:
                    choices += ["batch_switch"] * 1
                if self.batch_history:
                    choices += ["batch_resend"] * 2 + ["batch_conflict"] * 1
                action = self.rng.choice(choices)
                {
                    "create": self.do_create,
                    "resize": self.do_resize,
                    "bind": self.do_bind,
                    "unbind": self.do_unbind,
                    "delete": self.do_delete,
                    "resend": self.do_resend,
                    "conflict": self.do_conflict_probe,
                    "batch_chain": self.do_batch_chain,
                    "batch_switch": self.do_batch_switch,
                    "batch_resend": self.do_batch_resend,
                    "batch_conflict": self.do_batch_conflict_probe,
                }[action]()
            except Exception as exc:  # 单轮异常不应杀死 worker
                bump("server_error")
                add_record({"rid": None, "kind": "worker_exception",
                            "op": None, "req": None, "status": 0,
                            "code": "WORKER_EXCEPTION", "resp": str(exc),
                            "ts": round(time.time() - REPORT["started_at"], 3),
                            "worker": self.wid})
                time.sleep(0.05)


# --------------------------------------------------------------------------- #
# 报告 HTTP 服务
# --------------------------------------------------------------------------- #

class ReportHandler(BaseHTTPRequestHandler):
    server_version = "StressReport/1.0"

    def log_message(self, fmt, *args):
        pass  # 压测端日志由监控线程输出，避免刷屏

    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path in ("/health", "/api/health"):
            self.send_json(200, {"ok": True, "service": "stress",
                                 "run_id": RUN_ID,
                                 "running": REPORT["running"]})
        elif path == "/api/summary":
            with REPORT_LOCK:
                self.send_json(200, {
                    "ok": True, "run_id": RUN_ID,
                    "started_at": REPORT["started_at"],
                    "duration_sec": DURATION_SEC, "workers": WORKERS,
                    "running": REPORT["running"],
                    "stop_requested": REPORT["stop_requested"],
                    "stats": json.loads(json.dumps(REPORT["stats"])),
                    "record_count": len(REPORT["records"])})
        elif path == "/api/report":
            with REPORT_LOCK:
                payload = {
                    "ok": True, "run_id": RUN_ID,
                    "started_at": REPORT["started_at"],
                    "duration_sec": DURATION_SEC, "workers": WORKERS,
                    "pools": POOLS, "running": REPORT["running"],
                    "stop_requested": REPORT["stop_requested"],
                    "stats": json.loads(json.dumps(REPORT["stats"])),
                    "records": json.loads(json.dumps(REPORT["records"])),
                }
            self.send_json(200, payload)
        else:
            self.send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/control":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            try:
                body = json.loads(raw.decode("utf-8")) if raw else {}
            except Exception:
                body = {}
            if body.get("action") == "stop":
                REPORT["stop_requested"] = True
                STOP_EVENT.set()
                self.send_json(200, {"ok": True, "message": "压测停止信号已发送"})
            else:
                self.send_json(400, {"ok": False,
                                      "error": "unsupported action"})
        else:
            self.send_json(404, {"ok": False, "error": "not found"})


def monitor():
    last = 0
    while not STOP_EVENT.is_set():
        time.sleep(10)
        with REPORT_LOCK:
            s = json.loads(json.dumps(REPORT["stats"]))
            n = len(REPORT["records"])
        print(f"[stress:{RUN_ID}] t={int(time.time()-REPORT['started_at'])}s "
              f"records={n} sends={s['sends']} ok={s['ok']} "
              f"reject={s['business_reject']} server_err={s['server_error']} "
              f"transport_final={s['transport_error_final']} "
              f"resend_ok={s['resend_ok']}/{s['resend_sent']} "
              f"resend_mismatch={s['resend_mismatch']} "
              f"conflict={s['conflict_expected']}/{s['conflict_probes']} "
              f"batch_ok={s['batch_ok']}/{s['batch_sent']} "
              f"batch_reject={s['batch_reject']} "
              f"batch_resend={s['batch_resend_ok']}/{s['batch_resend_sent']} "
              f"batch_conflict={s['batch_conflict_expected']}/"
              f"{s['batch_conflict_probes']}",
              flush=True)
        last = s["sends"]


def main():
    print(f"[stress:{RUN_ID}] target={WORKBENCH_URL} workers={WORKERS} "
          f"duration={DURATION_SEC}s report=:{REPORT_PORT} pools={POOLS}",
          flush=True)
    server = ThreadingHTTPServer((REPORT_HOST, REPORT_PORT), ReportHandler)
    server.daemon_threads = True

    workers = [Worker(i) for i in range(WORKERS)]
    for w in workers:
        w.start()
    threading.Thread(target=monitor, daemon=True).start()

    def auto_stop():
        if DURATION_SEC and DURATION_SEC > 0:
            time.sleep(DURATION_SEC)
            REPORT["stop_requested"] = True
            STOP_EVENT.set()

    threading.Thread(target=auto_stop, daemon=True).start()

    def finalize():
        for w in workers:
            w.join(timeout=30)
        with REPORT_LOCK:
            REPORT["running"] = False
        print(f"[stress:{RUN_ID}] workload finished; "
              f"records={len(REPORT['records'])}", flush=True)

    threading.Thread(target=finalize, daemon=True).start()

    import signal
    signal.signal(signal.SIGTERM, lambda *a: os._exit(0))
    signal.signal(signal.SIGINT, lambda *a: os._exit(0))
    server.serve_forever()


if __name__ == "__main__":
    main()
