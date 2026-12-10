#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
网页工作台（BFF + 换库编排）。

  * 同源托管静态网页（管卷、多卷批事务、定格读快照、WAL 检查点、
    池容量明细、活动库与耗时、换库进度、核对结果）；
  * /api/write 把单步写请求转发给“当前活动状态库”（保持原幂等/冲突语义）；
  * /api/batch 把多卷批事务转发给活动库（批内原子、$ref 链式承接）；
  * /api/snapshots* 代理定格读快照的打开/游标分页/关闭；
  * /api/admin/checkpoint 与 /api/admin/wal 代理 WAL 检查点截断与统计；
  * 换库流程（后台线程）：预检新库 -> 清空新库 -> 若旧库有检查点则先恢复
    检查点基线 -> 分页拉取旧库 journal 并按条目类型用原请求体重放到新库
    （单步走 /api/write、批事务走 /api/batch，均天然幂等）-> 追平 ->
    在写闸门内最后排空、迁移未关读快照（含定格视图，新库仍可读可关）、
    比对新旧状态指纹 -> 原子切换活动指针并持久化 active；
  * 新库不可达 / 中途取消 / 迁移出错：活动库始终留用旧库；
  * /api/verify 拉取压测端确认回执与活动库内状态，逐项核对（含批事务
    成功回执逐字段比对与原子失败批的步号/原因形状）并校验容量不变量。

仅使用 Python 标准库。
"""

import hashlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")

HOST = os.environ.get("WORKBENCH_HOST", "0.0.0.0")
PORT = int(os.environ.get("WORKBENCH_PORT", "8080"))
OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://old-db:8080").rstrip("/")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://new-db:8080").rstrip("/")
STRESS_REPORT_URL = os.environ.get("STRESS_REPORT_URL",
                                   "http://stress:9090").rstrip("/")
DATA_DIR = os.environ.get("WORKBENCH_DATA_DIR", "/data")
ACTIVE_FILE = os.path.join(DATA_DIR, "active.json")

DB_REGISTRY = {
    "old": {"url": OLD_DB_URL, "label": "旧状态库", "container": "old-db"},
    "new": {"url": NEW_DB_URL, "label": "新状态库", "container": "new-db"},
}

# 容器间/本机调用一律绕过环境代理，避免宿主代理配置影响内网服务名访问
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

os.makedirs(DATA_DIR, exist_ok=True)

# --------------------------------------------------------------------------- #
# 小工具
# --------------------------------------------------------------------------- #

def http_request(method, url, body=None, headers=None, timeout=10):
    """发起 HTTP 请求，返回 (status, text)。连接失败抛 URLError/OSError。"""
    data = None
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        else:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with OPENER.open(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        # 业务回执（400/404/409 等）必须原样透传给调用方，不能当成传输故障
        return exc.code, exc.read().decode("utf-8", errors="replace")


def http_json(method, url, body=None, timeout=10):
    status, text = http_request(method, url, body=body, timeout=timeout)
    try:
        return status, json.loads(text)
    except Exception:
        return status, {"_raw": text}


def fingerprint(obj):
    """命令/状态片段的规范化指纹（与键顺序无关）。"""
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def fingerprint_state(snap):
    """对状态库快照中影响业务等价性的部分做规范化指纹。"""
    curated = {
        "seq": snap.get("seq"),
        "pools": snap.get("pools"),
        "volumes": snap.get("volumes"),
        "next_volume_id": snap.get("next_volume_id"),
        "requests": snap.get("requests"),
    }
    return fingerprint(curated)


def load_active():
    try:
        with open(ACTIVE_FILE, "r", encoding="utf-8") as fh:
            name = json.load(fh).get("active")
            if name in DB_REGISTRY:
                return name
    except Exception:
        pass
    return "old"


def persist_active(name):
    tmp = ACTIVE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"active": name, "since": time.time()}, fh)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, ACTIVE_FILE)


# --------------------------------------------------------------------------- #
# 运行态：活动库、延迟、换库控制
# --------------------------------------------------------------------------- #

ACTIVE_NAME = load_active()
ACTIVE_LOCK = threading.Lock()          # 保护 ACTIVE_NAME 读写
WRITE_GATE = threading.Lock()           # 写分发与最终切换的串行屏障
LATENCY_LOCK = threading.Lock()
LATENCY = {"old": None, "new": None}   # 最近一次探测毫秒


def record_latency(name, ms):
    with LATENCY_LOCK:
        prev = LATENCY.get(name)
        LATENCY[name] = ms if prev is None else round(prev * 0.6 + ms * 0.4, 2)


def get_active():
    with ACTIVE_LOCK:
        return ACTIVE_NAME


def set_active(name):
    global ACTIVE_NAME
    with ACTIVE_LOCK:
        ACTIVE_NAME = name
    persist_active(name)


def fetch_wal_stats(url, timeout=2.5):
    """取状态库 WAL/快照检查点统计；不可达返回 None。"""
    try:
        st, obj = http_json("GET", f"{url}/api/admin/wal", timeout=timeout)
        if st == 200 and isinstance(obj, dict) and obj.get("ok"):
            return {k: obj.get(k) for k in (
                "seq", "checkpoint_seq", "wal_entries", "wal_bytes",
                "open_snapshots", "snapshot_counter")}
    except Exception:
        return None
    return None


def replay_journal_entry(new_url, entry):
    """
    把旧库一条 journal 条目用【原始请求体】重放到新库。
    批事务条目（kind=batch 或体含 steps）走 /api/batch，其余走 /api/write。
    返回 (status, resp)；5xx/INTERNAL 视为迁移故障。
    """
    body = entry.get("request") or {}
    is_batch = (entry.get("kind") == "batch"
                or (isinstance(body, dict)
                    and (body.get("op") == "batch"
                         or isinstance(body.get("steps"), list))))
    path = "/api/batch" if is_batch else "/api/write"
    return http_json("POST", f"{new_url}{path}", body=body, timeout=20)


class SwitchController:
    def __init__(self):
        self.lock = threading.Lock()
        self.cancel_event = threading.Event()
        self.thread = None
        self.state = {
            "status": "idle",        # idle|running|done|cancelled|failed
            "target": None,
            "phase": None,           # checking|resetting|replaying|cutover|done
            "replayed": 0,
            "total": 0,
            "base_seq": 0,           # 旧库检查点基线 seq（restore 进新库）
            "snapshots_transferred": 0,
            "message": "尚未发起换库",
            "error": None,
            "started_at": None,
            "finished_at": None,
            "elapsed_ms": None,
            "log": [],
        }

    def _log(self, msg):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        with self.lock:
            self.state["log"].append(line)
            self.state["log"] = self.state["log"][-80:]
        print(f"[workbench-switch] {msg}", flush=True)

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(self.state, ensure_ascii=False))

    def start(self, target):
        with self.lock:
            if self.state["status"] == "running":
                return False, "换库正在进行中"
            if target not in DB_REGISTRY:
                return False, f"未知目标库 {target}"
            if target == get_active():
                return False, f"活动库已经是 {DB_REGISTRY[target]['label']}"
            self.cancel_event = threading.Event()
            self.state.update({
                "status": "running", "target": target, "phase": "checking",
                "replayed": 0, "total": 0, "base_seq": 0,
                "snapshots_transferred": 0,
                "message": "准备换库",
                "error": None, "started_at": time.time(),
                "finished_at": None, "elapsed_ms": None, "log": [],
            })
            self.thread = threading.Thread(
                target=self._run, args=(target,), daemon=True)
            self.thread.start()
            return True, "换库已发起"

    def cancel(self):
        with self.lock:
            running = self.state["status"] == "running"
            phase = self.state["phase"]
        if running and phase in ("checking", "resetting", "replaying"):
            self.cancel_event.set()
            self._log("收到取消请求，将在当前重放批次后中止，继续留用旧库")
            return True, "取消信号已发送"
        return False, "当前阶段不可取消（可能已进入最终切换）"

    def _fail(self, msg):
        with self.lock:
            self.state["status"] = "failed"
            self.state["phase"] = "failed"
            self.state["error"] = msg
            self.state["message"] = "换库失败，已留用旧状态库"
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log(f"换库失败：{msg}；活动库保持 {DB_REGISTRY[get_active()]['label']}")

    def _cancel_done(self):
        with self.lock:
            self.state["status"] = "cancelled"
            self.state["phase"] = "cancelled"
            self.state["message"] = "换库已取消，继续使用旧状态库"
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log("换库已取消，活动库仍为旧状态库")

    def _done(self, target, replayed, snapshots=0):
        with self.lock:
            self.state["status"] = "done"
            self.state["phase"] = "done"
            self.state["replayed"] = replayed
            self.state["snapshots_transferred"] = snapshots
            self.state["message"] = (
                f"已切换到{DB_REGISTRY[target]['label']}，"
                f"迁移 {replayed} 条 WAL 条目"
                + (f"与 {snapshots} 个未关读快照" if snapshots else "")
                + "，旧请求号/批事务/快照全部有效")
            self.state["finished_at"] = time.time()
            self.state["elapsed_ms"] = int(
                (self.state["finished_at"] - self.state["started_at"]) * 1000)
        self._log(f"换库完成：活动库 -> {target}，WAL 条目 {replayed}，"
                  f"读快照 {snapshots}")

    def _set_phase(self, phase, message=None, **kw):
        with self.lock:
            self.state["phase"] = phase
            if message:
                self.state["message"] = message
            self.state.update(kw)

    def _replay_pages(self, old, new, last_seq, PAGE, in_gate=False):
        """
        从 old 拉取 seq>last_seq 的 journal 页并逐条重放到 new。
        返回 (last_seq, replayed_delta)；取消时返回 None。
        """
        replayed = 0
        while not self.cancel_event.is_set():
            try:
                _, page = http_json(
                    "GET",
                    f"{old}/api/journal?after={last_seq}&limit={PAGE}",
                    timeout=15)
                entries = page.get("entries", [])
            except Exception as exc:
                # 单页失败可重试一轮；连续失败则判定换库失败留旧库
                self._log(f"拉取 journal 页失败，稍后重试：{exc}")
                time.sleep(0.2)
                try:
                    _, page = http_json(
                        "GET",
                        f"{old}/api/journal?after={last_seq}&limit={PAGE}",
                        timeout=15)
                    entries = page.get("entries", [])
                except Exception as exc2:
                    raise RuntimeError(f"拉取旧库 journal 失败：{exc2}")

            for e in entries:
                if self.cancel_event.is_set():
                    return None
                rid = (e.get("request") or {}).get("request_id")
                rst, rresp = replay_journal_entry(new, e)
                # 重放结果必须是“已处理”（2xx/4xx 都是引擎回执；
                # 只有 5xx/连接问题才算迁移故障）
                if rst >= 500 or (isinstance(rresp, dict)
                                  and (rresp.get("error") or {})
                                  .get("code") == "INTERNAL"):
                    raise RuntimeError(
                        f"重放请求 {rid} 失败 status={rst} resp={str(rresp)[:200]}")
                last_seq = int(e["seq"])
                replayed += 1
                with self.lock:
                    self.state["replayed"] = self.state.get("replayed", 0) + 1
            if len(entries) < PAGE:
                return last_seq, replayed
        return None

    def _transfer_snapshots(self, old, new):
        """把旧库当前未关读快照（含定格视图）原样导入新库。"""
        try:
            st, resp = http_json(
                "GET", f"{old}/api/snapshots?include_view=1", timeout=15)
            if st != 200 or not isinstance(resp, dict):
                raise RuntimeError(f"快照列表 status={st}")
            snaps = resp.get("snapshots", [])
            # 列表接口带 include_view 时每项含 view；防御性过滤
            snaps = [s for s in snaps if isinstance(s, dict) and s.get("view")]
            if not snaps:
                return 0
            rst, imp = http_json(
                "POST", f"{new}/api/admin/snapshots/import",
                body={"snapshots": snaps}, timeout=20)
            if rst != 200 or not (isinstance(imp, dict) and imp.get("ok")):
                raise RuntimeError(f"快照导入返回 {rst}: {str(imp)[:200]}")
            n = int(imp.get("imported", len(snaps)))
            self._log(f"已迁移 {n} 个未关读快照到新库（快照号与定格视图保持）")
            return n
        except Exception as exc:
            raise RuntimeError(f"迁移未关读快照失败：{exc}")

    def _run(self, target):
        old = DB_REGISTRY["old"]["url"]
        new = DB_REGISTRY[target]["url"]
        snapshots_done = 0
        try:
            # 1) 预检：新库必须可达（旧库是当前活动库，也确认一下）
            self._set_phase("checking", "正在探测新旧状态库…")
            t0 = time.time()
            try:
                st, h = http_json("GET", f"{new}/api/health", timeout=3)
                if st != 200 or not h.get("ok"):
                    raise RuntimeError(f"健康检查返回 {st}")
                record_latency(target, (time.time() - t0) * 1000)
            except Exception as exc:
                self._fail(f"新状态库不可达（{new}）：{exc}")
                return
            try:
                http_json("GET", f"{old}/api/health", timeout=3)
            except Exception as exc:
                self._fail(f"旧状态库不可达，无法迁移：{exc}")
                return
            self._log(f"新库可达 {new}，开始迁移")

            if self.cancel_event.is_set():
                self._cancel_done(); return

            # 2) 重置目标新库（保证可重复发起；新库此前可能有半成品）
            self._set_phase("resetting", "正在初始化新状态库…")
            try:
                st, _ = http_json("POST", f"{new}/api/admin/reset",
                                  body={}, timeout=10)
                if st != 200:
                    raise RuntimeError(f"reset 返回 {st}")
            except Exception as exc:
                self._fail(f"初始化新库失败：{exc}")
                return

            # 2.5) 若旧库打过检查点（WAL 已截断），先把检查点基线恢复进新库，
            #      之后只重放 checkpoint_seq 之后的 WAL 条目。
            last_seq = 0
            base_seq = 0
            try:
                st, cp = http_json("GET",
                                   f"{old}/api/admin/checkpoint/state", timeout=10)
                if st == 200 and isinstance(cp, dict) and cp.get("has_checkpoint") \
                        and isinstance(cp.get("state"), dict):
                    base_seq = int(cp.get("checkpoint_seq")
                                   or cp["state"].get("seq") or 0)
                    rst, _r = http_json(
                        "POST", f"{new}/api/admin/restore",
                        body={"state": cp["state"], "checkpoint_seq": base_seq},
                        timeout=30)
                    if rst != 200:
                        raise RuntimeError(f"restore 返回 {rst}")
                    last_seq = base_seq
                    with self.lock:
                        self.state["base_seq"] = base_seq
                    self._log(f"旧库检查点基线 seq={base_seq} 已恢复到新库，"
                              f"仅重放其后的 WAL")
            except Exception as exc:
                self._fail(f"恢复旧库检查点基线失败：{exc}")
                return

            # 3) 分页追旧库 journal，用原请求体重放到新库
            self._set_phase("replaying", "正在迁移历史请求与卷状态…",
                            replayed=0)
            try:
                _, meta = http_json("GET", f"{old}/api/journal/meta", timeout=10)
                total = int(meta.get("seq", 0))
                with self.lock:
                    self.state["total"] = total
            except Exception as exc:
                self._fail(f"读取旧库 journal 元数据失败：{exc}")
                return

            PAGE = 300
            try:
                outcome = self._replay_pages(old, new, last_seq, PAGE)
                if outcome is None:
                    self._cancel_done(); return
                last_seq, _delta = outcome
            except Exception as exc:
                self._fail(str(exc))
                return

            if self.cancel_event.is_set():
                self._cancel_done()
                return

            # 4) 写闸门：阻塞新的写分发，最后排空 -> 迁移快照 -> 指纹比对 -> 切指针
            self._set_phase("cutover", "正在无中断切换活动库（最后追平）…")
            with WRITE_GATE:
                if self.cancel_event.is_set():
                    self._cancel_done()
                    return
                try:
                    outcome = self._replay_pages(old, new, last_seq, PAGE, in_gate=True)
                    if outcome is None:
                        self._cancel_done()
                        return
                    last_seq, _delta = outcome

                    # 迁移旧库当前未关读快照（定格视图自包含，新库导入后
                    # 同一快照号仍可按游标读、可关闭）
                    snapshots_done = self._transfer_snapshots(old, new)
                    with self.lock:
                        self.state["snapshots_transferred"] = snapshots_done

                    # 一致性指纹比对：旧库 vs 新库
                    _, old_snap_resp = http_json(
                        "GET", f"{old}/api/state", timeout=20)
                    _, new_snap_resp = http_json(
                        "GET", f"{new}/api/state", timeout=20)
                    old_fp = fingerprint_state(old_snap_resp["state"])
                    new_fp = fingerprint_state(new_snap_resp["state"])
                    if old_fp != new_fp:
                        self._fail(
                            "切换前状态指纹不一致，已中止切换并留用旧库 "
                            f"(old={old_fp[:12]} new={new_fp[:12]})")
                        return

                    set_active(target)
                except Exception as exc:
                    self._fail(f"最终切换阶段出错：{exc}")
                    return

            replayed_total = self.snapshot().get("replayed", 0)
            self._done(target, replayed_total, snapshots_done)
        except Exception as exc:  # 兜底
            self._fail(f"未预期异常：{exc}")


SWITCH = SwitchController()


# --------------------------------------------------------------------------- #
# 核对：活动库状态 vs 压测确认回执（含批事务）
# --------------------------------------------------------------------------- #

def _reconcile_batch_record(rec, requests_map, result, counts):
    """核对一条压测批事务记录，返回计入的匹配数。"""
    kind = rec.get("kind", "batch")
    rid = rec.get("rid")
    db_rec = requests_map.get(rid)

    if kind == "batch_conflict":
        counts["batch_conflict_probes"] += 1
        resp = rec.get("resp") or {}
        code = (resp.get("error") or {}).get("code")
        if rec.get("status") == 409 and code == "REQUEST_CONFLICT":
            counts["batch_conflict_ok"] += 1
        else:
            result["mismatches"].append({
                "type": "batch_conflict_unexpected", "rid": rid,
                "detail": f"批改参探测应得 REQUEST_CONFLICT，实际 "
                          f"status={rec.get('status')} code={code}"})
        if db_rec is None:
            result["mismatches"].append({
                "type": "batch_conflict_rid_missing", "rid": rid})
        else:
            probe_fp = fingerprint(rec.get("req") or {})
            if db_rec["fp"] == probe_fp:
                result["mismatches"].append({
                    "type": "batch_conflict_fp_same", "rid": rid,
                    "detail": "批改参探测指纹竟与库内首参一致"})
        return 0

    if kind == "batch_resend":
        counts["batch_resend_sent"] += 1
        if db_rec is None:
            result["mismatches"].append({
                "type": "batch_resend_missing_in_db", "rid": rid,
                "detail": "批重送的批请求号在活动库请求日志中不存在"})
            return 0
        req_fp = fingerprint(rec.get("req") or {})
        if db_rec.get("fp") != req_fp:
            result["mismatches"].append({
                "type": "batch_fp_mismatch", "rid": rid,
                "detail": "批重送参数指纹与库内首参不一致"})
            return 0
        if db_rec.get("status") != rec.get("status") or \
                db_rec.get("body") != rec.get("resp"):
            result["mismatches"].append({
                "type": "batch_receipt_mismatch", "rid": rid,
                "detail": "批重送回执与库内首次批回执不一致"})
            return 0
        counts["batch_resend_matched"] += 1
        counts["batch_matched"] += 1
        return 1

    # kind == "batch"：成功批必须在库内且回执逐字段一致；
    # 原子失败批不落库（整批回滚），只需校验错误信封带步号与原因。
    if rec.get("status") == 200 and isinstance(rec.get("resp"), dict) \
            and rec["resp"].get("ok"):
        counts["batch_records"] += 1
        if db_rec is None:
            result["mismatches"].append({
                "type": "batch_missing_in_db", "rid": rid,
                "detail": "压测已确认成功的批事务在活动库请求日志中不存在"})
            return 0
        req_fp = fingerprint(rec.get("req") or {})
        if db_rec.get("fp") != req_fp:
            result["mismatches"].append({
                "type": "batch_fp_mismatch", "rid": rid,
                "detail": "批事务请求参数指纹与库内首参不一致"})
            return 0
        if db_rec.get("status") != rec.get("status") or \
                db_rec.get("body") != rec.get("resp"):
            result["mismatches"].append({
                "type": "batch_receipt_mismatch", "rid": rid,
                "detail": "库内批回执与压测确认批回执不一致",
                "db_status": db_rec.get("status"),
                "client_status": rec.get("status")})
            return 0
        counts["batch_matched"] += 1
        return 1

    # 原子失败批：HTTP 4xx，整批未生效；校验“步号 + 原因”齐备
    counts["batch_rejects"] += 1
    resp = rec.get("resp") or {}
    err = resp.get("error") or {}
    step = resp.get("step")
    if not isinstance(step, int) or step < 1 or not err.get("code"):
        result["mismatches"].append({
            "type": "batch_reject_shape_bad", "rid": rid,
            "detail": "失败批回执必须包含 1 起的步号 step 与 error.code",
            "resp": resp})
    return 0


def run_verify():
    active = get_active()
    db_url = DB_REGISTRY[active]["url"]
    result = {
        "ok": False, "active": active, "checked_at": time.time(),
        "mismatches": [], "counts": {}, "invariants": {},
        "stress": None, "stress_reachable": False,
    }
    # 先取压测回执快照，再取库内状态：凡已进入回执的请求必然已落库
    try:
        st, report = http_json("GET", f"{STRESS_REPORT_URL}/api/report",
                               timeout=15)
        if st != 200:
            raise RuntimeError(f"stress report status {st}")
        result["stress_reachable"] = True
        result["stress"] = {
            "run_id": report.get("run_id"),
            "running": report.get("running"),
            "stats": report.get("stats"),
        }
    except Exception as exc:
        result["reason"] = f"压测端报告不可达：{exc}"
        return result

    try:
        st, state_resp = http_json("GET", f"{db_url}/api/state", timeout=20)
        if st != 200:
            raise RuntimeError(f"state status {st}")
        snap = state_resp["state"]
    except Exception as exc:
        result["reason"] = f"活动状态库不可达：{exc}"
        return result

    requests_map = snap.get("requests", {})
    records = report.get("records", [])

    matched = 0
    resend_ok = 0
    resend_bad = 0
    conflict_probes = 0
    conflict_ok = 0
    worker_exceptions = 0
    skipped_records = 0
    seen_rids = set()
    batch_counts = {
        "batch_records": 0, "batch_matched": 0, "batch_rejects": 0,
        "batch_resend_sent": 0, "batch_resend_matched": 0,
        "batch_conflict_probes": 0, "batch_conflict_ok": 0,
    }

    for rec in records:
        kind = rec.get("kind", "op")
        # 这些是压测端的辅助记录，不是“已确认写回执”，不参与逐条比对
        if kind in ("worker_exception", "resend_mismatch"):
            skipped_records += 1
            if kind == "worker_exception":
                worker_exceptions += 1
            continue

        rid = rec.get("rid")
        if kind in ("batch", "batch_resend", "batch_conflict"):
            if rid:
                seen_rids.add(rid)
            matched += _reconcile_batch_record(
                rec, requests_map, result, batch_counts)
            continue

        seen_rids.add(rid)
        db_rec = requests_map.get(rid)

        if kind == "conflict_probe":
            conflict_probes += 1
            resp = rec.get("resp") or {}
            code = (resp.get("error") or {}).get("code")
            if rec.get("status") == 409 and code == "REQUEST_CONFLICT":
                conflict_ok += 1
            else:
                result["mismatches"].append({
                    "type": "conflict_probe_unexpected", "rid": rid,
                    "detail": f"改参探测应得 REQUEST_CONFLICT，实际 "
                              f"status={rec.get('status')} code={code}"})
            # 库中保留的应是该号首次参数指纹（与探测参数不同）
            if db_rec is None:
                result["mismatches"].append({
                    "type": "conflict_rid_missing", "rid": rid})
            else:
                probe_fp = fingerprint(rec.get("req") or {})
                if db_rec["fp"] == probe_fp:
                    result["mismatches"].append({
                        "type": "conflict_fp_same", "rid": rid,
                        "detail": "改参探测指纹竟与库内首参一致"})
            continue

        if db_rec is None:
            result["mismatches"].append({
                "type": "request_missing_in_db", "rid": rid,
                "op": rec.get("op"),
                "detail": "压测已确认的请求号在活动库请求日志中不存在"})
            continue

        req_fp = fingerprint(rec.get("req") or {})
        if db_rec.get("fp") != req_fp:
            result["mismatches"].append({
                "type": "fingerprint_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "请求参数指纹与库内首参不一致"})
            continue

        # 回执一致性：HTTP 状态与响应体逐字段比较（回执不含时间戳，确定生成）
        if db_rec.get("status") != rec.get("status") or \
                db_rec.get("body") != rec.get("resp"):
            result["mismatches"].append({
                "type": "receipt_mismatch", "rid": rid,
                "op": rec.get("op"),
                "detail": "库内回执与压测确认回执不一致",
                "db_status": db_rec.get("status"),
                "client_status": rec.get("status"),
                "db_body": db_rec.get("body"),
                "client_resp": rec.get("resp"),
            })
            continue

        matched += 1
        if kind == "resend":
            resend_ok += 1

    stats = report.get("stats", {})
    resend_bad = int(stats.get("resend_mismatch", 0) or 0)
    if resend_bad:
        result["mismatches"].append({
            "type": "stress_resend_mismatch",
            "detail": f"压测端自检发现 {resend_bad} 次重送回执与原回执不同"})
    batch_resend_bad = int(stats.get("batch_resend_mismatch", 0) or 0)
    if batch_resend_bad:
        result["mismatches"].append({
            "type": "stress_batch_resend_mismatch",
            "detail": f"压测端自检发现 {batch_resend_bad} 次批重送回执不一致"})

    # ---- 容量 / 卷号不变量（独立重算，不信任引擎记账） -------------------- #
    pools_cfg = snap.get("pools", {})
    volumes = snap.get("volumes", {})
    pool_invariants = []
    all_ids = []
    for pid, p in pools_cfg.items():
        used = 0
        live = 0
        deleted = 0
        for v in volumes.values():
            if v.get("pool") != pid:
                continue
            if v.get("deleted"):
                deleted += 1
            else:
                used += int(v["size_mib"])
                live += 1
        total = int(p["total_mib"])
        ok = used <= total
        pool_invariants.append({
            "pool": pid, "total_mib": total,
            "used_by_live_volumes_mib": used,
            "free_mib": total - used, "live_count": live,
            "deleted_count": deleted, "within_total": ok,
        })
        if not ok:
            result["mismatches"].append({
                "type": "capacity_exceeded", "pool": pid,
                "detail": f"未删卷之和 {used} > 池总额 {total}"})

    ids = sorted(int(v["id"]) for v in volumes.values())
    all_ids.extend(ids)
    next_id = int(snap.get("next_volume_id", 1))
    id_check_ok = (ids == list(range(1, next_id))) and len(ids) == len(set(ids))
    if not id_check_ok:
        result["mismatches"].append({
            "type": "volume_id_sequence",
            "detail": f"卷号序列异常 ids={ids[:20]}... next={next_id}"})

    # 已删卷不得仍以未删状态存在；且每个 deleted 卷都有 delete 成功回执
    deleted_but_live = [v["id"] for v in volumes.values() if v.get("deleted")
                       and v.get("host") is not None]
    if deleted_but_live:
        result["mismatches"].append({
            "type": "deleted_volume_bound", "ids": deleted_but_live})

    result["invariants"] = {
        "pools": pool_invariants,
        "volume_id_check_ok": id_check_ok,
        "total_volume_records": len(volumes),
        "live_volumes": sum(1 for v in volumes.values() if not v.get("deleted")),
        "deleted_volumes": sum(1 for v in volumes.values() if v.get("deleted")),
        "next_volume_id": next_id,
    }
    result["counts"] = {
        "stress_records": len(records),
        "distinct_rids_in_records": len(seen_rids),
        "db_requests": len(requests_map),
        "receipts_matched": matched,
        "resend_records_matched": resend_ok,
        "conflict_probes": conflict_probes,
        "conflict_probes_ok": conflict_ok,
        "stress_transport_errors": int(stats.get("transport_error", 0) or 0),
        "stress_server_errors": int(stats.get("server_error", 0) or 0),
        "stress_resend_mismatch": resend_bad,
        "stress_worker_exceptions": worker_exceptions,
        "skipped_aux_records": skipped_records,
        **batch_counts,
        "stress_batch_sent": int(stats.get("batch_sent", 0) or 0),
        "stress_batch_ok": int(stats.get("batch_ok", 0) or 0),
        "stress_batch_reject": int(stats.get("batch_reject", 0) or 0),
        "stress_batch_resend_mismatch": batch_resend_bad,
        "stress_batch_conflict_ok": int(stats.get("batch_conflict_expected", 0) or 0),
        "stress_batch_conflict_probes": int(stats.get("batch_conflict_probes", 0) or 0),
    }
    result["ok"] = not result["mismatches"]
    return result


# --------------------------------------------------------------------------- #
# HTTP Handler
# --------------------------------------------------------------------------- #

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "Workbench/1.0"

    def log_message(self, fmt, *args):
        print(f"[workbench] {self.address_string()} {fmt % args}", flush=True)

    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def send_bytes(self, status, data, ctype):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length > 0 else b""

    # -- GET --------------------------------------------------------------- #
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            if path == "/api/health":
                self.send_json(200, {"ok": True, "service": "workbench",
                                     "active": get_active()})
                return
            if path == "/api/status":
                self.handle_status()
                return
            if path == "/api/switch":
                self.send_json(200, {"ok": True, "switch": SWITCH.snapshot(),
                                     "active": get_active()})
                return
            if path == "/api/pools":
                self.proxy_active_get("/api/pools")
                return
            if path == "/api/volumes":
                self.proxy_active_get(self.path)  # 保留 query
                return
            if path == "/api/state":
                self.proxy_active_get("/api/state")
                return
            if path in ("/api/admin/wal", "/api/wal",
                        "/api/admin/checkpoint", "/api/checkpoint"):
                self.proxy_active_get(self.path)
                return
            if path == "/api/snapshots" or path.startswith("/api/snapshots/") \
                    or path == "/api/snapshot" or path.startswith("/api/snapshot/") \
                    or path == "/api/read-snapshots" \
                    or path.startswith("/api/read-snapshots/") \
                    or path == "/api/read-snapshot" \
                    or path.startswith("/api/read-snapshot/"):
                self.proxy_active_get(self.path)  # 快照游标分页，保留 query
                return
            if path == "/api/verify":
                try:
                    self.send_json(200, run_verify())
                except Exception as exc:
                    self.send_json(500, {"ok": False, "reason": str(exc)})
                return
            if path == "/api/stress/summary":
                try:
                    st, obj = http_json("GET", f"{STRESS_REPORT_URL}/api/summary",
                                         timeout=8)
                    self.send_json(st, obj)
                except Exception as exc:
                    self.send_json(200, {"ok": False,
                                          "reason": f"压测端不可达: {exc}"})
                return
            if path.startswith("/api/"):
                self.send_json(404, {"ok": False, "error": {
                    "code": "NOT_FOUND", "message": path}})
                return
            self.serve_static(path)
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    # -- POST -------------------------------------------------------------- #
    def do_POST(self):
        path = urlparse(self.path).path
        try:
            if path == "/api/write":
                self.handle_gated_write_proxy()
                return
            if path == "/api/batch" or path == "/api/batch/write" \
                    or path == "/api/transactions":
                self.handle_gated_write_proxy()
                return
            if path in ("/api/snapshots/open", "/api/snapshot/open",
                        "/api/read-snapshots/open", "/api/read-snapshot/open",
                        "/api/snapshots", "/api/snapshot",
                        "/api/read-snapshots", "/api/read-snapshot") \
                    or self._is_snapshot_close(path):
                # 打开/关闭快照会改变库内快照登记，同样经过写闸门，
                # 保证换库 cutover 与快照迁移之间边界清晰
                self.handle_gated_write_proxy()
                return
            if path in ("/api/admin/checkpoint", "/api/checkpoint"):
                # 检查点在状态库内持 LOCK 原子执行；经闸门与最终切换串行
                self.handle_gated_write_proxy()
                return
            if path == "/api/switch/start":
                raw = self.read_body()
                try:
                    body = json.loads(raw.decode("utf-8")) if raw else {}
                except Exception:
                    body = {}
                target = body.get("target", "new") if isinstance(body, dict) \
                    else "new"
                ok, msg = SWITCH.start(target)
                self.send_json(200 if ok else 409,
                               {"ok": ok, "message": msg,
                                "switch": SWITCH.snapshot(),
                                "active": get_active()})
                return
            if path == "/api/switch/cancel":
                ok, msg = SWITCH.cancel()
                self.send_json(200 if ok else 409,
                               {"ok": ok, "message": msg,
                                "switch": SWITCH.snapshot()})
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": path}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    def do_DELETE(self):
        path = urlparse(self.path).path
        try:
            if self._is_snapshot_close(path):
                # DELETE /api/snapshots/<id> 也关闭快照：转发为状态库同路径 DELETE
                self.handle_gated_write_proxy(method="DELETE")
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": path}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    @staticmethod
    def _is_snapshot_close(path):
        for prefix in ("/api/snapshots/", "/api/snapshot/",
                       "/api/read-snapshots/", "/api/read-snapshot/"):
            if path.startswith(prefix):
                rest = path[len(prefix):].strip("/")
                parts = rest.split("/")
                if len(parts) == 1 and parts[0].isdigit():
                    return True
                if len(parts) == 2 and parts[0].isdigit() and parts[1] == "close":
                    return True
        return False

    # -- 业务处理 ----------------------------------------------------------- #
    def handle_status(self):
        active = get_active()
        dbs = {}
        for name, meta in DB_REGISTRY.items():
            t0 = time.time()
            reachable = False
            latency = None
            info = {}
            try:
                st, h = http_json("GET", f"{meta['url']}/api/health", timeout=2.5)
                latency = round((time.time() - t0) * 1000, 2)
                reachable = st == 200 and bool(h.get("ok"))
                if reachable:
                    record_latency(name, latency)
                    info = {"seq": h.get("seq"), "volumes": h.get("volumes"),
                            "requests": h.get("requests"),
                            "checkpoint_seq": h.get("checkpoint_seq"),
                            "open_snapshots": h.get("open_snapshots")}
            except Exception as exc:
                latency = round((time.time() - t0) * 1000, 2)
                info = {"error": str(exc)}
            with LATENCY_LOCK:
                ema = LATENCY.get(name)
            wal = fetch_wal_stats(meta["url"])
            dbs[name] = {
                "url": meta["url"], "label": meta["label"],
                "container": meta["container"], "reachable": reachable,
                "latency_ms": ema if ema is not None else latency,
                "probe_ms": latency, **info, "wal": wal,
            }
        # 活动库池摘要
        pools = None
        active_reachable = dbs[active]["reachable"]
        if active_reachable:
            try:
                _, p = http_json("GET", f"{DB_REGISTRY[active]['url']}/api/pools",
                                 timeout=5)
                pools = p.get("pools")
            except Exception:
                pools = None
        self.send_json(200, {
            "ok": True, "active": active,
            "active_label": DB_REGISTRY[active]["label"],
            "active_url": DB_REGISTRY[active]["url"],
            "active_reachable": active_reachable,
            "dbs": dbs, "pools": pools,
            "switch": SWITCH.snapshot(),
            "server_time": time.time(),
        })

    def proxy_active_get(self, full_path):
        active = get_active()
        url = DB_REGISTRY[active]["url"] + full_path
        t0 = time.time()
        try:
            status, text = http_request("GET", url, timeout=20)
            record_latency(active, (time.time() - t0) * 1000)
            data = text.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)
        except Exception as exc:
            self.send_json(502, {"ok": False, "error": {
                "code": "ACTIVE_DB_UNREACHABLE",
                "message": f"活动库 {DB_REGISTRY[active]['label']} 不可达: {exc}"}})

    def handle_gated_write_proxy(self, method="POST"):
        """
        写/管理类请求统一经写闸门转发到活动库的【同路径】。
        写闸门：所有写分发串行经过；换库最终切换也持有同一把锁，
        因此切换瞬间不会有写落在旧库最后追平之后，也不会向客户端报错。
        批事务、快照打开/关闭、检查点同样过闸，保证 cutover 边界清晰。
        """
        raw = self.read_body() if method == "POST" else b""
        path = urlparse(self.path).path
        with WRITE_GATE:
            active = get_active()
            url = DB_REGISTRY[active]["url"] + path
            t0 = time.time()
            try:
                status, text = http_request(
                    method, url, body=(raw if method == "POST" else None),
                    headers={"Content-Type":
                             self.headers.get("Content-Type",
                                              "application/json")},
                    timeout=60)
                record_latency(active, (time.time() - t0) * 1000)
            except Exception as exc:
                self.send_json(502, {"ok": False, "error": {
                    "code": "ACTIVE_DB_UNREACHABLE",
                    "message": f"活动库 {DB_REGISTRY[active]['label']} "
                               f"请求失败: {exc}"}})
                return
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    # -- 静态文件 ----------------------------------------------------------- #
    def serve_static(self, path):
        if path == "/" or path == "/index.html":
            rel = "index.html"
        else:
            rel = path.lstrip("/")
        # 防目录穿越
        target = os.path.normpath(os.path.join(STATIC_DIR, rel))
        if not target.startswith(STATIC_DIR + os.sep) and target != STATIC_DIR:
            self.send_json(403, {"ok": False, "error": {"code": "FORBIDDEN"}})
            return
        if os.path.isdir(target):
            target = os.path.join(target, "index.html")
        if not os.path.isfile(target):
            self.send_bytes(404, b"not found", "text/plain; charset=utf-8")
            return
        ext = os.path.splitext(target)[1].lower()
        ctype = CONTENT_TYPES.get(ext, "application/octet-stream")
        with open(target, "rb") as fh:
            data = fh.read()
        self.send_bytes(200, data, ctype)


def main():
    print(f"[workbench] listening on {HOST}:{PORT} "
          f"old={OLD_DB_URL} new={NEW_DB_URL} stress={STRESS_REPORT_URL} "
          f"active={ACTIVE_NAME}", flush=True)
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    import signal
    signal.signal(signal.SIGTERM, lambda *a: os._exit(0))
    signal.signal(signal.SIGINT, lambda *a: os._exit(0))
    server.serve_forever()


if __name__ == "__main__":
    main()
