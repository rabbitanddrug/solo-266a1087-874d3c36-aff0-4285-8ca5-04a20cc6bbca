#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
状态库容器（旧库 / 新库共用同一份代码，靠环境变量区分）。

职责：
  * 多池容量、LUN 卷、主机绑定的权威状态；
  * 所有单步写操作带 request_id：同号同参返原回执，改参报 REQUEST_CONFLICT；
  * 建卷按全局递增卷号（从 1 开始）与版号 1，超池余量拒绝且不占号；
  * 调容 / 绑定 / 解绑凭当前版号乐观并发控制并递增版号；
  * 已绑卷禁绑他机、禁删；未绑卷凭版号删除并退回池容量，之后拒收改动；
  * 多卷批事务 POST /api/batch：一个 batch_id 下按序执行多步
    建卷/调容/绑解/删卷，步骤可用 {"$ref":"<步号>.<字段>"} 承接前步回执
    （卷号、版号等），后步因此能看到前步新状态与删除释放的余量；
    全部成功才把整批作为【单行 WAL 条目】单笔落盘并返回各步回执；
    任一步失败则整批丢弃（草稿上执行、绝不改权威状态），报步号与原因，
    卷号、版号、池容量均不变；成功批事务同样享受 batch_id 幂等/改参冲突；
  * 定格读快照 POST /api/snapshots/open：快照号从 1 起递增，打开时定格当前
    WAL seq 与当时池/卷全量视图；按卷号游标分页读取，不受并发写与 WAL 截断
    影响；关闭后再读返回 SNAPSHOT_CLOSED/SNAPSHOT_NOT_FOUND；
  * 检查点 POST /api/admin/checkpoint：无未关快照时把完整状态原子写入
    checkpoint.json 并把 journal.log 截断为 0 条/0 字节；有未关快照时拒绝；
    GET /api/admin/wal 返检查点序号、未关快照数、WAL 条数与字节；
  * 崩溃恢复：启动先载 checkpoint.json，再重放 journal.log 中其后的条目；
    末尾半写行（torn tail）按字节截除，遗留 *.tmp 临时文件清理，
    任何半批都不会被重放，已确认状态保留、seq/卷号/快照号续增。

仅使用 Python 标准库，容器内无需 pip 安装任何依赖，可离线构建/启动。
"""

import copy
import hashlib
import json
import os
import re
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #

HOST = os.environ.get("STATE_DB_HOST", "0.0.0.0")
PORT = int(os.environ.get("STATE_DB_PORT", "8080"))
NAME = os.environ.get("STATE_DB_NAME", "state-db")
DATA_DIR = os.environ.get("STATE_DATA_DIR", "/data")

DEFAULT_POOLS = [
    {"id": "pool-ssd", "total_mib": 16384},   # 16 GiB
    {"id": "pool-hdd", "total_mib": 32768},   # 32 GiB
    {"id": "pool-nvme", "total_mib": 8192},   # 8 GiB
]


def load_pools():
    raw = os.environ.get("STATE_POOLS", "").strip()
    if not raw:
        return copy.deepcopy(DEFAULT_POOLS)
    try:
        pools = json.loads(raw)
        assert isinstance(pools, list) and pools
        out = []
        seen = set()
        for p in pools:
            pid = str(p["id"])
            total = int(p["total_mib"])
            if pid in seen or total <= 0:
                raise ValueError("bad pool")
            seen.add(pid)
            out.append({"id": pid, "total_mib": total})
        return out
    except Exception as exc:  # 配置错误应尽早暴露
        raise SystemExit(f"[state-db:{NAME}] invalid STATE_POOLS: {exc}")


POOLS_CONFIG = load_pools()
JOURNAL_PATH = os.path.join(DATA_DIR, "journal.log")
CHECKPOINT_PATH = os.path.join(DATA_DIR, "checkpoint.json")
SNAPSHOTS_PATH = os.path.join(DATA_DIR, "snapshots.json")

os.makedirs(DATA_DIR, exist_ok=True)

# --------------------------------------------------------------------------- #
# 状态
# --------------------------------------------------------------------------- #

LOCK = threading.RLock()
JOURNAL_FH = None

CHECKPOINT_SEQ = 0          # 最近检查点定格的 seq
SNAPSHOTS = {}              # snapshot_id(int) -> {"id","seq","created_at","view"}
SNAPSHOT_COUNTER = 0        # 快照号计数器，从 0 起；首次 open 得 1
CLOSED_SNAPSHOT_IDS = set()  # 已关闭快照号（用于关闭后显式拒读）

MAX_BATCH_STEPS = 500
MAX_CLOSED_REMEMBER = 500


def initial_state():
    return {
        "seq": 0,  # 已提交 journal 条目数 / 最大序号
        "pools": {p["id"]: {"id": p["id"], "total_mib": p["total_mib"]}
                  for p in POOLS_CONFIG},
        "volumes": {},          # key: str(volume_id) -> volume dict
        "next_volume_id": 1,    # 全局递增卷号，只增不复用
        "requests": {},         # request_id/batch_id -> {fp, status, body}
        "entries": [],          # journal 条目（内存镜像，仅含检查点之后的 WAL）
    }


STATE = initial_state()


def fingerprint(body):
    """命令规范化指纹：与字段顺序无关，用于同号同参判定。"""
    canon = json.dumps(body, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def is_pos_int(v):
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def pool_used_mib(st, pool_id, exclude_volume_id=None):
    total = 0
    for vid, vol in st["volumes"].items():
        if vol["deleted"] or vol["pool"] != pool_id:
            continue
        if exclude_volume_id is not None and int(vid) == exclude_volume_id:
            continue
        total += vol["size_mib"]
    return total


def err_envelope(rid, op, code, message, status):
    return status, {
        "ok": False,
        "request_id": rid,
        "op": op,
        "error": {"code": code, "message": message},
    }


def ok_envelope(rid, op, receipt, status=200):
    return status, {"ok": True, "request_id": rid, "op": op, "receipt": receipt}


# --------------------------------------------------------------------------- #
# 领域命令（纯状态变更，不触碰 requests / journal）
# --------------------------------------------------------------------------- #

def apply_command(st, body):
    """对 st 执行一条已通过信封检查的写命令，返回 (http_status, response)。"""
    rid = body.get("request_id")
    op = body.get("op")

    if op == "create":
        pool_id = body.get("pool")
        size = body.get("size_mib")
        if not isinstance(pool_id, str) or pool_id not in st["pools"]:
            return err_envelope(rid, op, "BAD_REQUEST",
                                f"未知存储池: {pool_id!r}", 400)
        if not is_pos_int(size):
            return err_envelope(rid, op, "BAD_REQUEST",
                                "size_mib 必须是正整数 MiB", 400)
        pool = st["pools"][pool_id]
        used = pool_used_mib(st, pool_id)
        free = pool["total_mib"] - used
        if size > free:
            # 超池余量：拒绝且不分配卷号
            return err_envelope(
                rid, op, "INSUFFICIENT_CAPACITY",
                f"池 {pool_id} 余量 {free} MiB，申请 {size} MiB 超出余量，"
                f"已拒绝且不占用卷号", 409)
        vid = st["next_volume_id"]
        st["next_volume_id"] = vid + 1
        vol = {
            "id": vid,
            "pool": pool_id,
            "size_mib": size,
            "version": 1,
            "host": None,
            "deleted": False,
            "created_request": rid,
        }
        st["volumes"][str(vid)] = vol
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": pool_id, "size_mib": size,
            "version": 1, "host": None, "deleted": False,
        })

    # 以下操作都针对已存在卷，先做公共校验
    vid_raw = body.get("volume_id")
    version = body.get("version")
    if not is_pos_int(vid_raw):
        return err_envelope(rid, op, "BAD_REQUEST",
                            "volume_id 必须是正整数", 400)
    if not is_pos_int(version):
        return err_envelope(rid, op, "BAD_REQUEST",
                            "version 必须是正整数版本号", 400)
    vol = st["volumes"].get(str(vid_raw))
    if vol is None:
        return err_envelope(rid, op, "VOLUME_NOT_FOUND",
                            f"卷号 {vid_raw} 不存在", 404)
    if vol["deleted"]:
        return err_envelope(rid, op, "VOLUME_DELETED",
                            f"卷 {vid_raw} 已删除并退回容量，拒收后续改动", 409)
    if vol["version"] != version:
        return err_envelope(
            rid, op, "VERSION_CONFLICT",
            f"卷 {vid_raw} 版本过期：请求基于版号 {version}，"
            f"当前版号 {vol['version']}，请用当前版号重试", 409)

    vid = vol["id"]

    if op == "resize":
        new_size = body.get("size_mib")
        if not is_pos_int(new_size):
            return err_envelope(rid, op, "BAD_REQUEST",
                                "size_mib 必须是正整数 MiB", 400)
        old_size = vol["size_mib"]
        if new_size > old_size:
            others_used = pool_used_mib(st, vol["pool"], exclude_volume_id=vid)
            total = st["pools"][vol["pool"]]["total_mib"]
            if others_used + new_size > total:
                free = total - pool_used_mib(st, vol["pool"])
                return err_envelope(
                    rid, op, "INSUFFICIENT_CAPACITY",
                    f"池 {vol['pool']} 余量 {free} MiB，调容至 {new_size} MiB "
                    f"超出余量（当前 {old_size} MiB）", 409)
        vol["size_mib"] = new_size
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "size_mib": new_size,
            "version": vol["version"], "host": vol["host"],
            "deleted": False,
        })

    if op == "bind":
        host = body.get("host")
        if not isinstance(host, str) or not host.strip() or len(host) > 64:
            return err_envelope(rid, op, "BAD_REQUEST",
                                "host 必须是非空字符串（<=64 字符）", 400)
        if vol["host"] is not None:
            # 独占绑定：已绑卷禁止绑定到（任何）主机，包括另一台
            return err_envelope(
                rid, op, "VOLUME_BOUND",
                f"卷 {vid} 已独占绑定主机 {vol['host']}，"
                f"禁止再绑定主机 {host}", 409)
        vol["host"] = host
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "size_mib": vol["size_mib"],
            "version": vol["version"], "host": host, "deleted": False,
        })

    if op == "unbind":
        if vol["host"] is None:
            return err_envelope(rid, op, "NOT_BOUND",
                                f"卷 {vid}  当前未绑定主机，无需解绑", 409)
        old_host = vol["host"]
        vol["host"] = None
        vol["version"] += 1
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "size_mib": vol["size_mib"],
            "version": vol["version"], "host": None,
            "unbound_from": old_host, "deleted": False,
        })

    if op == "delete":
        if vol["host"] is not None:
            return err_envelope(
                rid, op, "VOLUME_BOUND_DELETE_FORBIDDEN",
                f"卷 {vid} 仍绑定主机 {vol['host']}，已绑卷禁止删除，请先解绑",
                409)
        freed = vol["size_mib"]
        vol["deleted"] = True
        # 删除不递增版号；后续任何改动都会先命中 VOLUME_DELETED
        return ok_envelope(rid, op, {
            "volume_id": vid, "pool": vol["pool"], "freed_mib": freed,
            "version": vol["version"], "host": None, "deleted": True,
        })

    return err_envelope(rid, op, "UNKNOWN_OP", f"未知操作: {op!r}", 400)


# --------------------------------------------------------------------------- #
# 批事务：引用解析 + 草稿上顺序执行 + 全过提交
# --------------------------------------------------------------------------- #

class BatchFormatError(Exception):
    """批信封/引用格式错误（400）。"""


_REF_PATH_RE = re.compile(
    r"^(?:steps\[)?(\d+)(?:\])?(?:\.receipt)?\.([A-Za-z_][A-Za-z0-9_]*)$")
_TEMPLATE_RE = re.compile(
    r"^\{\{\s*(?:steps\[)?(\d+)(?:\])?(?:\.receipt)?\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}$")
_DOLLAR_RE = re.compile(r"^\$(\d+)\.([A-Za-z_][A-Za-z0-9_]*)$")


def _ref_lookup(spec, receipts):
    """把 '0.volume_id' / 'steps[0].receipt.version' 等解析为前步回执字段值。"""
    if isinstance(spec, dict):
        idx = spec.get("ref", spec.get("step", spec.get("index")))
        field = spec.get("field", spec.get("key"))
        if not is_pos_int(idx) or not isinstance(field, str):
            raise BatchFormatError(f"引用对象必须含正整数 ref 与字符串 field: {spec!r}")
        idx = int(idx) - (1 if spec.get("one_based") else 0)
        path = f"{idx}.{field}"
    else:
        path = str(spec)
    m = _REF_PATH_RE.match(path)
    if not m:
        raise BatchFormatError(f"无法识别的步骤引用: {spec!r}（形如 \"0.volume_id\"）")
    idx = int(m.group(1))
    field = m.group(2)
    if idx < 0 or idx >= len(receipts):
        raise BatchFormatError(f"引用第 {idx + 1} 步回执，但该步尚未执行或不存在")
    receipt = receipts[idx]
    if field not in receipt:
        raise BatchFormatError(f"第 {idx + 1} 步回执不含字段 {field!r}")
    return copy.deepcopy(receipt[field])


def resolve_refs(node, receipts):
    """递归把步骤体中的引用标记替换为已完成前步的回执值。"""
    if isinstance(node, dict):
        if "$ref" in node:
            return _ref_lookup(node["$ref"], receipts)
        if "ref" in node and ("field" in node or "key" in node):
            return _ref_lookup(node, receipts)
        return {k: resolve_refs(v, receipts) for k, v in node.items()}
    if isinstance(node, list):
        return [resolve_refs(v, receipts) for v in node]
    if isinstance(node, str):
        m = _TEMPLATE_RE.match(node) or _DOLLAR_RE.match(node)
        if m:
            return _ref_lookup(f"{m.group(1)}.{m.group(2)}", receipts)
    return node


def extract_batch_envelope(body):
    if not isinstance(body, dict):
        raise BatchFormatError("批事务请求体必须是 JSON 对象")
    bid = body.get("request_id") or body.get("batch_id") or body.get("id") \
        or body.get("batch_request_id")
    if not isinstance(bid, str) or not bid.strip():
        raise BatchFormatError("批事务必须携带非空 request_id（批请求号）")
    bid = bid.strip()
    steps = body.get("steps")
    if steps is None:
        steps = body.get("operations") or body.get("commands") \
            or body.get("items") or body.get("batch")
    if not isinstance(steps, list) or not steps:
        raise BatchFormatError("批事务必须包含非空 steps 数组（按序执行的多步命令）")
    if len(steps) > MAX_BATCH_STEPS:
        raise BatchFormatError(f"单批最多 {MAX_BATCH_STEPS} 步")
    for i, step in enumerate(steps):
        if not isinstance(step, dict):
            raise BatchFormatError(f"第 {i + 1} 步必须是 JSON 对象")
    return bid, steps


def batch_failure_response(bid, step_no, step_index, op, status, inner):
    err = (inner or {}).get("error") or {}
    envelope = {
        "ok": False,
        "request_id": bid,
        "op": "batch",
        "error": {
            "code": err.get("code", "BATCH_STEP_FAILED"),
            "message": err.get("message", "批事务某一步失败"),
            "step": step_no,
            "step_no": step_no,
            "step_index": step_index,
        },
        # 步号从 1 起，便于调用方定位；同时给 0 基下标
        "step": step_no,
        "step_no": step_no,
        "step_index": step_index,
        "failed_step": {"step": step_no, "index": step_index, "op": op},
        "steps_executed": step_index,
        "step_response": inner,
    }
    return status, envelope


def execute_batch(st, body):
    """
    在 st 的【深拷贝草稿】上按序执行整批。
    返回 (http_status, response_envelope, draft_or_None, step_views)。
    任一步失败：draft 丢弃，权威 st 完全不变。
    """
    bid, raw_steps = extract_batch_envelope(body)  # 格式错误抛 BatchFormatError

    draft = copy.deepcopy(st)
    receipts = []
    step_views = []
    for i, raw_step in enumerate(raw_steps):
        step_no = i + 1
        try:
            step = resolve_refs(copy.deepcopy(raw_step), receipts)
        except BatchFormatError as exc:
            _st, inner = err_envelope(bid, "batch", "BATCH_BAD_REQUEST",
                                      str(exc), 400)
            return batch_failure_response(
                bid, step_no, i,
                raw_step.get("op") if isinstance(raw_step, dict) else None,
                400, inner) + (None, [])
        if not isinstance(step, dict):
            _st, inner = err_envelope(bid, "batch", "BATCH_BAD_REQUEST",
                                      f"第 {step_no} 步必须是 JSON 对象", 400)
            return batch_failure_response(
                bid, step_no, i, None, 400, inner) + (None, [])
        # 每步有独立追踪号（错误信封可读）；不影响批级幂等指纹（指纹用原始体）
        if not isinstance(step.get("request_id"), str) or not step["request_id"]:
            step["request_id"] = f"{bid}#step-{step_no:03d}"

        step_status, step_resp = apply_command(draft, step)
        if not (200 <= step_status < 300 and isinstance(step_resp, dict)
                and step_resp.get("ok")):
            return batch_failure_response(
                bid, step_no, i, step.get("op"), step_status, step_resp) \
                + (None, step_views)

        receipt = step_resp["receipt"]
        receipts.append(receipt)
        step_views.append({
            "step": step_no,
            "index": i,
            "op": step.get("op"),
            "request_id": step["request_id"],
            "receipt": copy.deepcopy(receipt),
        })

    batch_receipt = {
        "batch_id": bid,
        "request_id": bid,
        "op": "batch",
        "step_count": len(raw_steps),
        "steps": step_views,
        "receipts": [copy.deepcopy(sv["receipt"]) for sv in step_views],
        # 兼容不同调用方对“各步回执列表”的命名
        "results": step_views,
        "items": step_views,
        "step_receipts": [copy.deepcopy(sv["receipt"]) for sv in step_views],
    }
    status, envelope = ok_envelope(bid, "batch", batch_receipt)
    return status, envelope, draft, step_views


# --------------------------------------------------------------------------- #
# Journal 持久化、检查点与崩溃恢复
# --------------------------------------------------------------------------- #

def atomic_write_json(path, obj):
    """临时文件 + fsync + 原子 rename + 目录 fsync，保证目标文件要么旧要么新。"""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    try:
        dfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


def cleanup_stale_temp_files():
    """启动时清理上次崩溃可能遗留的 *.tmp（原子写的临时文件从不被当作权威数据）。"""
    try:
        names = os.listdir(DATA_DIR)
    except OSError:
        return
    for name in names:
        if name.endswith(".tmp") or name.endswith(".tmp.bak") or name.endswith(".tmp.part"):
            try:
                os.remove(os.path.join(DATA_DIR, name))
                print(f"[state-db:{NAME}] removed stale temp file {name}", flush=True)
            except OSError:
                pass


def open_journal():
    global JOURNAL_FH
    JOURNAL_FH = open(JOURNAL_PATH, "a", encoding="utf-8")


def append_journal(entry):
    line = json.dumps(entry, ensure_ascii=False, separators=(",", ":"))
    JOURNAL_FH.write(line + "\n")
    JOURNAL_FH.flush()
    os.fsync(JOURNAL_FH.fileno())


def truncate_journal_locked():
    """调用方持有 LOCK 且 JOURNAL_FH 已打开：把 WAL 截断为 0 字节并持久化。"""
    if JOURNAL_FH is not None:
        JOURNAL_FH.flush()
        JOURNAL_FH.seek(0)
        JOURNAL_FH.truncate()
        JOURNAL_FH.flush()
        os.fsync(JOURNAL_FH.fileno())
    else:
        with open(JOURNAL_PATH, "w", encoding="utf-8") as fh:
            fh.flush()
            os.fsync(fh.fileno())


def recover_journal_entries():
    """
    读取 WAL 全部条目；对末尾半写行（或任何首个不可解析尾部）按字节截除。
    返回 (entries, torn_removed)。空行跳过；每条必须是含 seq/request 的 JSON。
    """
    if not os.path.exists(JOURNAL_PATH):
        return [], False
    with open(JOURNAL_PATH, "rb") as fh:
        data = fh.read()
    entries = []
    pos = 0
    bad_offset = None
    while pos < len(data):
        nl = data.find(b"\n", pos)
        if nl == -1:
            line = data[pos:]
            next_pos = len(data)
        else:
            line = data[pos:nl]
            next_pos = nl + 1
        stripped = line.strip()
        if stripped:
            try:
                entry = json.loads(stripped.decode("utf-8"))
                if not isinstance(entry, dict) or "seq" not in entry \
                        or "request" not in entry:
                    raise ValueError("bad entry shape")
            except Exception:
                bad_offset = pos
                break
            entries.append(entry)
        pos = next_pos
    torn_removed = False
    if bad_offset is not None:
        # 截掉从坏行起点开始的所有内容（半写只可能发生在 WAL 尾部）
        with open(JOURNAL_PATH, "r+b") as fh:
            fh.truncate(bad_offset)
            fh.flush()
            os.fsync(fh.fileno())
        torn_removed = True
        print(f"[state-db:{NAME}] recovered torn WAL tail at byte {bad_offset}, "
              f"kept {len(entries)} complete entries", flush=True)
    return entries, torn_removed


def apply_replayed_entry(st, entry):
    """重放一条已完整落盘的 WAL 条目（不再次落盘），重建状态与回执日志。"""
    body = entry["request"]
    rid = body.get("request_id") if isinstance(body, dict) else None
    if entry.get("kind") == "batch" or (isinstance(body, dict)
                                        and (body.get("op") == "batch"
                                             or isinstance(body.get("steps"), list))):
        status, resp, draft, _views = execute_batch(st, body)
        if status != 200:
            # 已提交的批事务在重放时必须成功；否则说明日志/状态不一致，应响亮失败
            raise RuntimeError(f"batch entry seq={entry.get('seq')} replay failed: "
                               f"{resp.get('error')}")
        st["volumes"] = draft["volumes"]
        st["next_volume_id"] = draft["next_volume_id"]
        bid = body.get("request_id") or body.get("batch_id")
        st["requests"][bid] = {"fp": fingerprint(body), "status": status, "body": resp}
    else:
        status, resp = apply_command(st, body)
        st["requests"][rid] = {
            "fp": fingerprint(body), "status": status, "body": resp}
    st["seq"] = int(entry["seq"])
    st["entries"].append(entry)


def replay_journal(entries):
    """启动时重放（调用前已载入检查点；seq<=CHECKPOINT_SEQ 的旧条目跳过）。"""
    for entry in entries:
        if int(entry.get("seq", 0)) <= CHECKPOINT_SEQ:
            continue
        apply_replayed_entry(STATE, entry)


# --------------------------------------------------------------------------- #
# 检查点 / 读快照持久化
# --------------------------------------------------------------------------- #

def curated_state(st):
    return {
        "seq": st["seq"],
        "pools": copy.deepcopy(st["pools"]),
        "volumes": copy.deepcopy(st["volumes"]),
        "next_volume_id": st["next_volume_id"],
        "requests": copy.deepcopy(st["requests"]),
    }


def load_checkpoint():
    """启动时载入检查点作为基线（原子 rename 保证 checkpoint.json 完整）。"""
    global CHECKPOINT_SEQ
    if not os.path.exists(CHECKPOINT_PATH):
        return False
    with open(CHECKPOINT_PATH, "r", encoding="utf-8") as fh:
        cp = json.load(fh)
    st = cp.get("state")
    if not isinstance(st, dict) or not isinstance(st.get("volumes"), dict):
        raise RuntimeError(f"checkpoint 文件格式无效: {CHECKPOINT_PATH}")
    STATE["seq"] = int(st.get("seq", 0))
    STATE["pools"] = st.get("pools") or initial_state()["pools"]
    STATE["volumes"] = st["volumes"]
    STATE["next_volume_id"] = int(st.get("next_volume_id", 1))
    STATE["requests"] = st.get("requests") or {}
    STATE["entries"] = []
    CHECKPOINT_SEQ = int(cp.get("checkpoint_seq", STATE["seq"]))
    print(f"[state-db:{NAME}] loaded checkpoint seq={CHECKPOINT_SEQ} "
          f"volumes={len(STATE['volumes'])} requests={len(STATE['requests'])}",
          flush=True)
    return True


def read_checkpoint_file():
    if not os.path.exists(CHECKPOINT_PATH):
        return None
    with open(CHECKPOINT_PATH, "r", encoding="utf-8") as fh:
        return json.load(fh)


def write_checkpoint_locked():
    """调用方持 LOCK：落检查点并截断 WAL，返回统计。"""
    global CHECKPOINT_SEQ
    cp = {
        "version": 1,
        "checkpoint_seq": STATE["seq"],
        "created_at": time.time(),
        "name": NAME,
        "state": curated_state(STATE),
    }
    atomic_write_json(CHECKPOINT_PATH, cp)
    truncate_journal_locked()
    STATE["entries"] = []
    CHECKPOINT_SEQ = STATE["seq"]
    return wal_stats_locked()


def wal_stats_locked():
    try:
        wal_bytes = os.path.getsize(JOURNAL_PATH) if os.path.exists(JOURNAL_PATH) else 0
    except OSError:
        wal_bytes = 0
    return {
        "ok": True,
        "name": NAME,
        "seq": STATE["seq"],
        "checkpoint_seq": CHECKPOINT_SEQ,
        "wal_entries": len(STATE["entries"]),
        "wal_bytes": wal_bytes,
        "open_snapshots": len(SNAPSHOTS),
        "snapshot_counter": SNAPSHOT_COUNTER,
    }


def snapshot_public(snap, include_view=False):
    view = snap["view"]
    out = {
        "ok": True,
        "id": snap["id"],
        "snapshot_id": snap["id"],
        "seq": snap["seq"],
        "created_at": snap.get("created_at"),
        "volume_count": len(view["volumes"]),
        "pool_ids": sorted(view["pools"].keys()),
        "open": True,
    }
    if include_view:
        out["view"] = copy.deepcopy(view)
    return out


def persist_snapshots_locked():
    payload = {
        "counter": SNAPSHOT_COUNTER,
        "closed": sorted(CLOSED_SNAPSHOT_IDS)[-MAX_CLOSED_REMEMBER:],
        "snapshots": [
            {"id": s["id"], "seq": s["seq"], "created_at": s.get("created_at"),
             "view": s["view"]}
            for s in SNAPSHOTS.values()
        ],
    }
    atomic_write_json(SNAPSHOTS_PATH, payload)


def load_snapshots():
    global SNAPSHOT_COUNTER
    if not os.path.exists(SNAPSHOTS_PATH):
        return
    try:
        with open(SNAPSHOTS_PATH, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception as exc:
        print(f"[state-db:{NAME}] snapshots file unreadable, start empty: {exc}",
              flush=True)
        return
    SNAPSHOT_COUNTER = int(data.get("counter", 0))
    for item in data.get("snapshots", []):
        try:
            sid = int(item["id"])
            view = item["view"]
            assert isinstance(view, dict) and isinstance(view.get("volumes"), dict)
            SNAPSHOTS[sid] = {
                "id": sid,
                "seq": int(item.get("seq", 0)),
                "created_at": item.get("created_at"),
                "view": view,
            }
            SNAPSHOT_COUNTER = max(SNAPSHOT_COUNTER, sid)
        except Exception:
            continue
    for cid in data.get("closed", []):
        try:
            CLOSED_SNAPSHOT_IDS.add(int(cid))
        except Exception:
            pass
    if SNAPSHOTS:
        print(f"[state-db:{NAME}] restored {len(SNAPSHOTS)} open read snapshots "
              f"counter={SNAPSHOT_COUNTER}", flush=True)


def open_snapshot_locked():
    global SNAPSHOT_COUNTER
    SNAPSHOT_COUNTER += 1
    sid = SNAPSHOT_COUNTER
    snap = {
        "id": sid,
        "seq": STATE["seq"],  # 定格序号
        "created_at": time.time(),
        "view": {
            "pools": copy.deepcopy(STATE["pools"]),
            "volumes": copy.deepcopy(STATE["volumes"]),
            "next_volume_id": STATE["next_volume_id"],
        },
    }
    SNAPSHOTS[sid] = snap
    persist_snapshots_locked()
    return snap


def close_snapshot_locked(sid):
    global CLOSED_SNAPSHOT_IDS
    snap = SNAPSHOTS.pop(sid, None)
    CLOSED_SNAPSHOT_IDS.add(sid)
    if len(CLOSED_SNAPSHOT_IDS) > MAX_CLOSED_REMEMBER:
        CLOSED_SNAPSHOT_IDS = set(
            sorted(CLOSED_SNAPSHOT_IDS)[-MAX_CLOSED_REMEMBER:])
    persist_snapshots_locked()
    return snap is not None


def import_snapshots_locked(items):
    """换库编排把旧库未关快照（含定格视图）导入新库，保持快照号与可读性。"""
    global SNAPSHOT_COUNTER
    imported = 0
    for item in items or []:
        if not isinstance(item, dict):
            continue
        try:
            sid = int(item.get("id") or item.get("snapshot_id"))
            view = item.get("view")
            if not isinstance(view, dict) or not isinstance(view.get("volumes"), dict):
                continue
            if sid not in SNAPSHOTS:
                SNAPSHOTS[sid] = {
                    "id": sid,
                    "seq": int(item.get("seq", 0)),
                    "created_at": item.get("created_at"),
                    "view": view,
                }
                imported += 1
            SNAPSHOT_COUNTER = max(SNAPSHOT_COUNTER, sid)
        except Exception:
            continue
    persist_snapshots_locked()
    return imported, len(SNAPSHOTS)


def snapshot_pools(snap):
    view = snap["view"]
    pools = []
    for pid, p in view["pools"].items():
        used = 0
        live = deleted = 0
        for v in view["volumes"].values():
            if v.get("pool") != pid:
                continue
            if v.get("deleted"):
                deleted += 1
            else:
                used += int(v["size_mib"])
                live += 1
        pools.append({
            "id": pid, "total_mib": p["total_mib"],
            "used_mib": used, "free_mib": p["total_mib"] - used,
            "live_count": live, "deleted_count": deleted,
            "snapshot_seq": snap["seq"],
        })
    pools.sort(key=lambda x: x["id"])
    return pools


def snapshot_volume_page(snap, cursor, limit):
    vols = sorted(snap["view"]["volumes"].values(), key=lambda v: v["id"])
    after = [v for v in vols if int(v["id"]) > cursor]
    page = [copy.deepcopy(v) for v in after[:limit]]
    has_more = len(after) > limit
    next_cursor = page[-1]["id"] if page else cursor
    return page, next_cursor, has_more, len(vols)


# --------------------------------------------------------------------------- #
# HTTP 服务
# --------------------------------------------------------------------------- #

def canonical_api_path(path):
    """把同义路径规范化为内部主路径（兼容不同调用方的命名习惯）。"""
    p = path
    # 读快照别名：/api/read-snapshots[/<id>/...]、/api/read-snapshot/...
    p = p.replace("/api/read-snapshots/", "/api/snapshots/", 1)
    p = p.replace("/api/read-snapshot/", "/api/snapshots/", 1)
    if p in ("/api/read-snapshots", "/api/read-snapshot"):
        p = "/api/snapshots"
    # 检查点 / WAL 别名
    if p == "/api/checkpoint":
        p = "/api/admin/checkpoint"
    if p in ("/api/checkpoint-now", "/api/admin/checkpoint-now",
             "/api/admin/truncate-wal"):
        p = "/api/admin/checkpoint"
    if p in ("/api/wal", "/api/wal-stats", "/api/admin/wal-stats"):
        p = "/api/admin/wal"
    return p


class Handler(BaseHTTPRequestHandler):
    server_version = f"StateDB/{NAME}"

    def log_message(self, fmt, *args):
        # 简洁日志，进入容器 docker logs
        print(f"[state-db:{NAME}] {self.address_string()} {fmt % args}",
              flush=True)

    # -- 基础收发 ----------------------------------------------------------- #
    def send_json(self, status, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def read_json_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""
        try:
            obj = json.loads(raw.decode("utf-8")) if raw else None
        except Exception:
            return None, "请求体不是合法 JSON"
        if not isinstance(obj, dict):
            return None, "请求体必须是 JSON 对象"
        return obj, None

    def send_error_json(self, status, code, message, extra=None):
        obj = {"ok": False, "error": {"code": code, "message": message}}
        if extra:
            obj.update(extra)
        self.send_json(status, obj)

    # -- 路由辅助 ----------------------------------------------------------- #
    def _snapshot_path_parts(self, path):
        """把 /api/snapshots[/<id>[/<sub>]] （含单数别名）拆成 (sid, sub)。"""
        norm = path
        if norm.startswith("/api/snapshot/"):
            norm = "/api/snapshots/" + norm[len("/api/snapshot/"):]
        elif norm == "/api/snapshot":
            norm = "/api/snapshots"
        parts = [p for p in norm.split("/") if p]
        # ['api','snapshots', ...]
        if len(parts) >= 2 and parts[0] == "api" and parts[1] == "snapshots":
            rest = parts[2:]
            sid = None
            sub = None
            if rest:
                try:
                    sid = int(rest[0])
                except ValueError:
                    return None, None, False
                if len(rest) >= 2:
                    sub = rest[1]
            return sid, sub, True
        return None, None, False

    # -- GET ---------------------------------------------------------------- #
    def do_GET(self):
        parsed = urlparse(self.path)
        path = canonical_api_path(parsed.path)
        qs = parse_qs(parsed.query)
        try:
            if path == "/api/health":
                with LOCK:
                    self.send_json(200, {
                        "ok": True, "service": "state-db", "name": NAME,
                        "seq": STATE["seq"],
                        "volumes": len(STATE["volumes"]),
                        "requests": len(STATE["requests"]),
                        "checkpoint_seq": CHECKPOINT_SEQ,
                        "open_snapshots": len(SNAPSHOTS),
                    })
                return
            if path == "/api/pools":
                with LOCK:
                    pools = []
                    for pid, p in STATE["pools"].items():
                        used = pool_used_mib(STATE, pid)
                        live = sum(1 for v in STATE["volumes"].values()
                                   if v["pool"] == pid and not v["deleted"])
                        deleted = sum(1 for v in STATE["volumes"].values()
                                      if v["pool"] == pid and v["deleted"])
                        pools.append({
                            "id": pid, "total_mib": p["total_mib"],
                            "used_mib": used, "free_mib": p["total_mib"] - used,
                            "live_count": live, "deleted_count": deleted,
                        })
                    pools.sort(key=lambda x: x["id"])
                self.send_json(200, {"ok": True, "pools": pools})
                return
            if path == "/api/volumes":
                include_deleted = qs.get("include_deleted", ["0"])[0] in (
                    "1", "true", "yes")
                with LOCK:
                    vols = [copy.deepcopy(v) for v in STATE["volumes"].values()
                            if include_deleted or not v["deleted"]]
                vols.sort(key=lambda v: v["id"])
                self.send_json(200, {"ok": True, "volumes": vols})
                return
            if path == "/api/state":
                with LOCK:
                    snap = {
                        "name": NAME,
                        "seq": STATE["seq"],
                        "pools": copy.deepcopy(STATE["pools"]),
                        "volumes": copy.deepcopy(STATE["volumes"]),
                        "next_volume_id": STATE["next_volume_id"],
                        "requests": copy.deepcopy(STATE["requests"]),
                    }
                self.send_json(200, {"ok": True, "state": snap})
                return
            if path == "/api/journal/meta":
                with LOCK:
                    self.send_json(200, {
                        "ok": True, "seq": STATE["seq"],
                        "entries": len(STATE["entries"]),
                        "checkpoint_seq": CHECKPOINT_SEQ})
                return
            if path == "/api/journal":
                after = int(qs.get("after", ["0"])[0])
                limit = int(qs.get("limit", ["500"])[0])
                limit = max(1, min(limit, 2000))
                with LOCK:
                    items = [e for e in STATE["entries"] if e["seq"] > after]
                    page = items[:limit]
                    has_more = len(items) > limit
                    next_after = page[-1]["seq"] if page else after
                    self.send_json(200, {
                        "ok": True, "entries": copy.deepcopy(page),
                        "next_after": next_after, "has_more": has_more,
                        "total_after": len(items)})
                return
            if path == "/api/admin/wal" or path == "/api/admin/checkpoint":
                with LOCK:
                    self.send_json(200, wal_stats_locked())
                return
            if path == "/api/admin/checkpoint/state":
                cp = read_checkpoint_file()
                if cp is None:
                    self.send_json(200, {"ok": True, "has_checkpoint": False})
                else:
                    self.send_json(200, {
                        "ok": True, "has_checkpoint": True,
                        "checkpoint_seq": cp.get("checkpoint_seq", 0),
                        "created_at": cp.get("created_at"),
                        "state": cp.get("state"),
                    })
                return
            if path == "/api/snapshots" or path in ("/api/snapshot",):
                include_view = qs.get("include_view", ["0"])[0] in (
                    "1", "true", "yes")
                with LOCK:
                    snaps = [snapshot_public(s, include_view=include_view)
                             for s in sorted(SNAPSHOTS.values(),
                                             key=lambda s: s["id"])]
                    payload = {"ok": True, "snapshots": snaps,
                               "counter": SNAPSHOT_COUNTER,
                               "open_count": len(SNAPSHOTS)}
                self.send_json(200, payload)
                return

            sid, sub, is_snap_route = self._snapshot_path_parts(path)
            if is_snap_route:
                self.handle_snapshot_read(sid, sub, qs)
                return

            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": f"未知路径 {path}"}})
        except ValueError as exc:
            self.send_error_json(400, "BAD_REQUEST", f"参数错误: {exc}")
        except Exception as exc:  # 兜底，避免连接线程异常静默
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    def handle_snapshot_read(self, sid, sub, qs):
        if sid is None:
            self.send_error_json(400, "SNAPSHOT_BAD_REQUEST", "快照号必须是正整数")
            return
        with LOCK:
            snap = SNAPSHOTS.get(sid)
            if snap is None:
                if sid in CLOSED_SNAPSHOT_IDS:
                    self.send_error_json(
                        409, "SNAPSHOT_CLOSED",
                        f"读快照 #{sid} 已关闭，拒绝读取（快照只在打开期间可查）",
                        {"snapshot_id": sid, "closed": True})
                else:
                    self.send_error_json(
                        404, "SNAPSHOT_NOT_FOUND",
                        f"读快照 #{sid} 不存在（可能从未打开或已随重置清除）",
                        {"snapshot_id": sid})
                return
            if sub in (None, "state", "meta"):
                self.send_json(200, {
                    "ok": True, "snapshot": snapshot_public(snap),
                    "pools": snapshot_pools(snap)})
                return
            if sub == "pools":
                self.send_json(200, {"ok": True, "snapshot_id": sid,
                                      "seq": snap["seq"],
                                      "pools": snapshot_pools(snap)})
                return
            if sub == "volumes":
                cursor_raw = qs.get("cursor", qs.get("after", ["0"]))[0]
                try:
                    cursor = int(cursor_raw)
                    if cursor < 0:
                        raise ValueError
                except ValueError:
                    self.send_error_json(400, "BAD_REQUEST",
                                         "cursor 必须是非负整数卷号游标")
                    return
                limit = int(qs.get("limit", ["200"])[0])
                limit = max(1, min(limit, 2000))
                page, next_cursor, has_more, total = snapshot_volume_page(
                    snap, cursor, limit)
                self.send_json(200, {
                    "ok": True, "snapshot_id": sid, "seq": snap["seq"],
                    "cursor": cursor, "next_cursor": next_cursor,
                    "next": next_cursor,
                    "has_more": has_more, "limit": limit,
                    "total_volumes": total,
                    "volumes": page})
                return
            self.send_error_json(404, "NOT_FOUND",
                                 f"快照子资源 {sub!r} 不存在（支持 volumes/pools/state）")

    # -- POST --------------------------------------------------------------- #
    def do_POST(self):
        path = canonical_api_path(urlparse(self.path).path)
        try:
            if path == "/api/write":
                self.handle_write()
                return
            if path == "/api/batch" or path == "/api/batch/write" \
                    or path == "/api/transactions":
                self.handle_batch()
                return
            if path == "/api/admin/reset":
                self.handle_reset()
                return
            if path == "/api/admin/checkpoint":
                self.handle_checkpoint()
                return
            if path == "/api/admin/restore":
                self.handle_restore()
                return
            if path == "/api/admin/snapshots/import":
                self.handle_snapshot_import()
                return
            if path in ("/api/snapshots/open", "/api/snapshot/open",
                        "/api/snapshots", "/api/snapshot"):
                self.handle_snapshot_open()
                return
            sid, sub, is_snap_route = self._snapshot_path_parts(path)
            if is_snap_route and sub == "close":
                self.handle_snapshot_close(sid)
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": f"未知路径 {path}"}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    def do_DELETE(self):
        path = canonical_api_path(urlparse(self.path).path)
        try:
            sid, sub, is_snap_route = self._snapshot_path_parts(path)
            if is_snap_route and (sub is None or sub == "close"):
                self.handle_snapshot_close(sid)
                return
            self.send_json(404, {"ok": False, "error": {
                "code": "NOT_FOUND", "message": f"未知路径 {path}"}})
        except Exception as exc:
            try:
                self.send_json(500, {"ok": False, "error": {
                    "code": "INTERNAL", "message": str(exc)}})
            except Exception:
                pass

    # -- 单步写命令 --------------------------------------------------------- #
    def handle_write(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_JSON", "message": err}})
            return
        rid = body.get("request_id")
        op = body.get("op")
        if not isinstance(rid, str) or not rid:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "写操作必须携带非空 request_id"}})
            return
        if not isinstance(op, str) or not op:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_REQUEST", "message": "写操作必须携带 op"}})
            return

        fp = fingerprint(body)
        with LOCK:
            prior = STATE["requests"].get(rid)
            if prior is not None:
                if prior["fp"] == fp:
                    # 同号同参：原样返回首次回执（含首次的业务拒绝）
                    self.send_json(prior["status"], prior["body"])
                    return
                # 同号改参：冲突，且不覆盖原回执
                self.send_json(409, {
                    "ok": False, "request_id": rid, "op": op,
                    "error": {"code": "REQUEST_CONFLICT",
                              "message": "同一 request_id 携带了不同参数，"
                                         "请为新操作使用新的请求号"}})
                return

            status, resp = apply_command(STATE, body)
            STATE["requests"][rid] = {
                "fp": fp, "status": status, "body": resp}
            STATE["seq"] += 1
            entry = {"seq": STATE["seq"], "request": body}
            append_journal(entry)
            STATE["entries"].append(entry)
        self.send_json(status, resp)

    # -- 批事务 ------------------------------------------------------------- #
    def handle_batch(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_json(400, {"ok": False, "error": {
                "code": "BAD_JSON", "message": err}})
            return
        try:
            bid, _steps = extract_batch_envelope(body)
        except BatchFormatError as exc:
            self.send_error_json(400, "BATCH_BAD_REQUEST", str(exc))
            return

        fp = fingerprint(body)
        with LOCK:
            prior = STATE["requests"].get(bid)
            if prior is not None:
                if prior["fp"] == fp:
                    # 同批号同参：原样返回首次批回执（各步回执逐字段一致）
                    self.send_json(prior["status"], prior["body"])
                    return
                self.send_json(409, {
                    "ok": False, "request_id": bid, "op": "batch",
                    "error": {"code": "REQUEST_CONFLICT",
                              "message": "同一批事务请求号携带了不同步骤参数，"
                                         "请为新批事务使用新的请求号"}})
                return

            status, resp, draft, _views = execute_batch(STATE, body)
            if status == 200:
                # 全过：草稿中的卷/号一次性承接为权威状态（单笔落盘）
                STATE["volumes"] = draft["volumes"]
                STATE["next_volume_id"] = draft["next_volume_id"]
                STATE["requests"][bid] = {
                    "fp": fp, "status": status, "body": resp}
                STATE["seq"] += 1
                entry = {"seq": STATE["seq"], "kind": "batch", "request": body}
                append_journal(entry)  # 整批一行 JSON：半写只会丢整批，不露半批
                STATE["entries"].append(entry)
            # 任一步失败：不登记、不占 seq、不写 WAL，权威状态原封不动
        self.send_json(status, resp)

    # -- 管理：重置 / 检查点 / 恢复 / 快照导入 ------------------------------ #
    def handle_reset(self):
        with LOCK:
            truncate_journal_locked()
            fresh = initial_state()
            STATE["seq"] = fresh["seq"]
            STATE["pools"] = fresh["pools"]
            STATE["volumes"] = fresh["volumes"]
            STATE["next_volume_id"] = fresh["next_volume_id"]
            STATE["requests"] = fresh["requests"]
            STATE["entries"] = fresh["entries"]
            global CHECKPOINT_SEQ, SNAPSHOT_COUNTER
            CHECKPOINT_SEQ = 0
            SNAPSHOT_COUNTER = 0
            SNAPSHOTS.clear()
            CLOSED_SNAPSHOT_IDS.clear()
            for path in (CHECKPOINT_PATH, SNAPSHOTS_PATH,
                         CHECKPOINT_PATH + ".tmp", SNAPSHOTS_PATH + ".tmp"):
                try:
                    os.remove(path)
                except OSError:
                    pass
        print(f"[state-db:{NAME}] state reset by admin", flush=True)
        self.send_json(200, {"ok": True, "name": NAME, "seq": 0,
                             "checkpoint_seq": 0, "open_snapshots": 0})

    def handle_checkpoint(self):
        _body, err = self.read_json_body()
        if err is not None:
            # 检查点也允许空体/非 JSON（页面按钮可能不带体）；仅当有体且非法才拒
            pass
        with LOCK:
            if SNAPSHOTS:
                stats = wal_stats_locked()
                self.send_json(409, {
                    "ok": False,
                    "error": {
                        "code": "SNAPSHOTS_OPEN",
                        "message": f"仍有 {len(SNAPSHOTS)} 个未关闭读快照，"
                                   f"为保证定格读可追溯，暂不能截断 WAL；"
                                   f"请先关闭全部读快照再打检查点"},
                    "open_snapshots": len(SNAPSHOTS),
                    "wal": stats,
                })
                return
            try:
                stats = write_checkpoint_locked()
            except Exception as exc:
                self.send_json(500, {"ok": False, "error": {
                    "code": "CHECKPOINT_FAILED", "message": str(exc)}})
                return
        print(f"[state-db:{NAME}] checkpoint seq={stats['checkpoint_seq']} "
              f"wal_entries=0 wal_bytes=0", flush=True)
        self.send_json(200, {"ok": True, "checkpoint": stats, **stats})

    def handle_restore(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_error_json(400, "BAD_JSON", err)
            return
        st = body.get("state") if isinstance(body, dict) else None
        if not isinstance(st, dict) or not isinstance(st.get("volumes"), dict):
            self.send_error_json(400, "BAD_REQUEST",
                                 "restore 需要 {state: {seq,pools,volumes,...}}")
            return
        with LOCK:
            # 目标库通常刚 reset；这里仍把 WAL 截空，基线以检查点状态为准
            truncate_journal_locked()
            STATE["seq"] = int(st.get("seq", 0))
            STATE["pools"] = copy.deepcopy(st.get("pools")
                                           or initial_state()["pools"])
            STATE["volumes"] = copy.deepcopy(st["volumes"])
            STATE["next_volume_id"] = int(st.get("next_volume_id", 1))
            STATE["requests"] = copy.deepcopy(st.get("requests") or {})
            STATE["entries"] = []
            cp_seq = int(body.get("checkpoint_seq") or STATE["seq"])
            global CHECKPOINT_SEQ
            CHECKPOINT_SEQ = cp_seq
            atomic_write_json(CHECKPOINT_PATH, {
                "version": 1, "checkpoint_seq": cp_seq,
                "created_at": time.time(), "name": NAME,
                "state": curated_state(STATE)})
        print(f"[state-db:{NAME}] restored checkpoint base seq={cp_seq} "
              f"volumes={len(STATE['volumes'])}", flush=True)
        self.send_json(200, {"ok": True, "name": NAME, "seq": STATE["seq"],
                             "checkpoint_seq": cp_seq})

    # -- 读快照 ------------------------------------------------------------- #
    def handle_snapshot_open(self):
        _body, _err = self.read_json_body()
        with LOCK:
            snap = open_snapshot_locked()
            pub = snapshot_public(snap)
        print(f"[state-db:{NAME}] snapshot #{snap['id']} opened at seq "
              f"{snap['seq']} volumes={pub['volume_count']}", flush=True)
        self.send_json(200, {"ok": True, "snapshot": pub,
                             "snapshot_id": snap["id"], "id": snap["id"],
                             "snapshot_number": snap["id"],
                             "seq": snap["seq"]})

    def handle_snapshot_close(self, sid):
        if sid is None or not is_pos_int(sid):
            self.send_error_json(400, "SNAPSHOT_BAD_REQUEST", "快照号必须是正整数")
            return
        with LOCK:
            existed = close_snapshot_locked(sid)
        print(f"[state-db:{NAME}] snapshot #{sid} closed (existed={existed})",
              flush=True)
        # 关闭幂等：重复关闭也返成功；但关闭后的读会被拒
        self.send_json(200, {"ok": True, "snapshot_id": sid,
                             "closed": True, "existed": existed})

    def handle_snapshot_import(self):
        body, err = self.read_json_body()
        if err is not None:
            self.send_error_json(400, "BAD_JSON", err)
            return
        items = body.get("snapshots") if isinstance(body, dict) else None
        if not isinstance(items, list):
            self.send_error_json(400, "BAD_REQUEST",
                                 "import 需要 {snapshots: [...]}")
            return
        with LOCK:
            imported, total = import_snapshots_locked(items)
        print(f"[state-db:{NAME}] imported {imported} snapshots, open total={total}",
              flush=True)
        self.send_json(200, {"ok": True, "imported": imported,
                             "open_snapshots": total,
                             "snapshot_counter": SNAPSHOT_COUNTER})


def main():
    cleanup_stale_temp_files()
    load_checkpoint()
    entries, torn = recover_journal_entries()
    replay_journal(entries)
    load_snapshots()
    open_journal()
    if torn:
        print(f"[state-db:{NAME}] startup recovery done; seq={STATE['seq']} "
              f"next_volume_id={STATE['next_volume_id']}", flush=True)
    print(f"[state-db:{NAME}] listening on {HOST}:{PORT} "
          f"data={DATA_DIR} pools={[p['id'] for p in POOLS_CONFIG]} "
          f"replayed_seq={STATE['seq']} checkpoint_seq={CHECKPOINT_SEQ} "
          f"open_snapshots={len(SNAPSHOTS)}", flush=True)
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True

    def _shutdown(signum, frame):
        # 每条提交均已 fsync；直接退出不丢状态
        os._exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    server.serve_forever()


if __name__ == "__main__":
    main()
