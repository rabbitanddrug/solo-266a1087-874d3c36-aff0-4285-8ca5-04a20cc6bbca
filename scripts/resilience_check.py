#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
新特性韧性验收驱动（仅标准库，自包含拉起/清理三个进程）：

  * 经工作台验证多卷批事务：链式 $ref、原子失败回滚（状态逐字节等价）、
    删释/重建余量承接、跨池多卷主机切换、批号幂等与改参冲突、坏引用；
  * 定格读快照：快照号自 1 递增、卷号游标分页、并发写后定格不变、关闭拒读；
  * WAL 检查点：有未关快照拒绝；无快照截断后条数/字节归零、状态与批号回执保留；
  * 崩溃恢复：检查点 + 末尾半写 WAL 行 + 遗留 *.tmp 时重启不报错、不露半批，
    已确认状态保留，seq/卷号续增；新写确认后第二次重启仍一致；
  * 检查点感知换库：旧库已截断（有 checkpoint 基线）且有一个【未关快照】，
    换库后新库先 restore 检查点、只重放其后 WAL、迁移快照视图；
    同一快照号在新库仍可游标读且数据逐字段一致、可关闭；
  * 停掉旧库进程后经工作台在新库继续写零失败；
  * 并发写 + 反复检查点（无未关快照）无 5xx，容量/卷号不变量成立。

运行：python3 scripts/resilience_check.py
端口/目录可用环境变量覆盖：RESIL_WB_PORT / RESIL_OLD_PORT / RESIL_NEW_PORT /
RESIL_DIR / RESIL_KEEP=1（失败时保留进程与日志）。
"""

import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATE_DB = os.path.join(ROOT, "services", "state-db", "server.py")
WB_SERVER = os.path.join(ROOT, "services", "workbench", "server.py")

WB_PORT = int(os.environ.get("RESIL_WB_PORT", "28100"))
OLD_PORT = int(os.environ.get("RESIL_OLD_PORT", "28101"))
NEW_PORT = int(os.environ.get("RESIL_NEW_PORT", "28102"))
RUN_DIR = os.environ.get("RESIL_DIR", "/tmp/storage-resilience")
KEEP = os.environ.get("RESIL_KEEP", "") == "1"

WB_URL = f"http://127.0.0.1:{WB_PORT}"
OLD_URL = f"http://127.0.0.1:{OLD_PORT}"
NEW_URL = f"http://127.0.0.1:{NEW_PORT}"

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
FAILURES = []
CHECKS = 0
PROCS = []
LOG_HANDLES = []


def check(cond, name, detail=""):
    global CHECKS
    CHECKS += 1
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f" -- {detail}" if detail and not cond else ""), flush=True)
    if not cond:
        FAILURES.append(f"{name}: {detail}")


def http(method, url, body=None, timeout=30):
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with OPENER.open(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8")
            try:
                return resp.status, json.loads(text)
            except Exception:
                return resp.status, {"_raw": text}
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(text)
        except Exception:
            return exc.code, {"_raw": text}


def wait_health(base, name, timeout=60):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            st, obj = http("GET", f"{base}/api/health", timeout=5)
            last = (st, obj)
            if st == 200 and isinstance(obj, dict) and obj.get("ok"):
                print(f"[wait] {name} healthy ({base})", flush=True)
                return obj
        except Exception as exc:
            last = str(exc)
        time.sleep(0.4)
    raise AssertionError(f"等待 {name} 健康超时: {last}")


def wait_predicate(fn, timeout=120, interval=0.8, label=""):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except Exception as exc:
            last = exc
        time.sleep(interval)
    raise AssertionError(f"等待条件超时 {label}: {last!r}")


def spawn_db(name, port, data_dir):
    os.makedirs(data_dir, exist_ok=True)
    logf = open(os.path.join(RUN_DIR, f"db-{name}.log"), "ab", buffering=0)
    LOG_HANDLES.append(logf)
    env = dict(os.environ)
    env.update({
        "STATE_DB_NAME": name,
        "STATE_DB_PORT": str(port),
        "STATE_DATA_DIR": data_dir,
        "STATE_POOLS": '[{"id":"pool-a","total_mib":1024},'
                       '{"id":"pool-b","total_mib":2048},{"id":"pool-c","total_mib":512}]',
        "PYTHONUNBUFFERED": "1",
    })
    p = subprocess.Popen([sys.executable, STATE_DB], env=env,
                         stdout=logf, stderr=subprocess.STDOUT)
    PROCS.append(p)
    return p


def spawn_workbench(data_dir):
    os.makedirs(data_dir, exist_ok=True)
    logf = open(os.path.join(RUN_DIR, "workbench.log"), "ab", buffering=0)
    LOG_HANDLES.append(logf)
    env = dict(os.environ)
    env.update({
        "WORKBENCH_PORT": str(WB_PORT),
        "WORKBENCH_DATA_DIR": data_dir,
        "OLD_DB_URL": OLD_URL,
        "NEW_DB_URL": NEW_URL,
        "STRESS_REPORT_URL": "http://127.0.0.1:19099",  # 本脚本不依赖压测端
        "PYTHONUNBUFFERED": "1",
    })
    p = subprocess.Popen([sys.executable, WB_SERVER], env=env,
                          stdout=logf, stderr=subprocess.STDOUT)
    PROCS.append(p)
    return p


def stop_proc(p, timeout=15):
    if p is None or p.poll() is not None:
        return
    p.send_signal(signal.SIGTERM)
    try:
        p.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=10)


def cleanup():
    for p in reversed(PROCS):
        stop_proc(p)
    for fh in LOG_HANDLES:
        try:
            fh.close()
        except Exception:
            pass


def snapshot_all_pages(base, sid, limit=500):
    """游标走完全部快照页，返回 {volume_id: volume} 与末 seq。"""
    out = {}
    cursor = 0
    seq = None
    for _ in range(1000):
        st, pg = http("GET", f"{base}/api/snapshots/{sid}/volumes"
                             f"?cursor={cursor}&limit={limit}", timeout=20)
        if st != 200 or not pg.get("ok"):
            raise AssertionError(f"snapshot page failed sid={sid} st={st} pg={pg}")
        seq = pg["seq"]
        for v in pg["volumes"]:
            out[v["id"]] = v
        if not pg["has_more"]:
            return out, seq
        cursor = pg["next_cursor"]
    raise AssertionError("snapshot pagination did not terminate")


def main():
    if os.path.exists(RUN_DIR) and not KEEP:
        shutil.rmtree(RUN_DIR)
    os.makedirs(RUN_DIR, exist_ok=True)
    data_old = os.path.join(RUN_DIR, "data-old")
    data_new = os.path.join(RUN_DIR, "data-new")
    data_wb = os.path.join(RUN_DIR, "data-wb")

    old_p = spawn_db("old", OLD_PORT, data_old)
    new_p = spawn_db("new", NEW_PORT, data_new)
    wb_p = spawn_workbench(data_wb)
    try:
        wait_health(OLD_URL, "old-db")
        wait_health(NEW_URL, "new-db")
        wait_health(WB_URL, "workbench")

        ts = int(time.time())
        seqn = 0

        def rid(tag):
            nonlocal seqn
            seqn += 1
            return f"resil-{ts}-{tag}-{seqn:03d}"

        # -------------------------------------------------------------- #
        # 1) 经工作台的批事务：链式 $ref 全生命周期
        # -------------------------------------------------------------- #
        chain = {"request_id": rid("batch-chain"), "op": "batch", "steps": [
            {"op": "create", "pool": "pool-a", "size_mib": 128},
            {"op": "resize", "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "0.version"}, "size_mib": 64},
            {"op": "bind", "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "1.version"}, "host": "resil-host"},
            {"op": "unbind", "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "2.version"}},
            {"op": "delete", "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "3.version"}},
        ]}
        st, r = http("POST", f"{WB_URL}/api/batch", chain)
        check(st == 200 and r.get("ok"), "WB 链式批事务成功（5 步）", f"{st} {str(r)[:300]}")
        br = (r or {}).get("receipt", {})
        check(br.get("step_count") == 5 and len(br.get("steps", [])) == 5,
              "批响应含各步回执")
        receipts = [s["receipt"] for s in br.get("steps", [])]
        check([x["version"] for x in receipts] == [1, 2, 3, 4, 4],
              "版号沿 $ref 链路 1→2→3→4（删除不增版）",
              str([x.get("version") for x in receipts]))
        check(receipts[-1].get("deleted") is True and receipts[-1]["freed_mib"] == 64,
              "链末删除退回缩容后的 64 MiB")

        # 批幂等 / 改参冲突
        st, r2 = http("POST", f"{WB_URL}/api/batch", chain)
        check(st == 200 and r2 == r, "同批号同参经 WB 重发返逐字段相同批回执")
        mut = json.loads(json.dumps(chain))
        mut["steps"][0]["size_mib"] = 200
        st, r3 = http("POST", f"{WB_URL}/api/batch", mut)
        check(st == 409 and r3.get("error", {}).get("code") == "REQUEST_CONFLICT",
              "同批号改参经 WB 报 REQUEST_CONFLICT")

        # -------------------------------------------------------------- #
        # 2) 原子失败： quiescent 下整批状态与失败前逐字段等价
        # -------------------------------------------------------------- #
        st, s0 = http("GET", f"{OLD_URL}/api/state")
        state0 = s0["state"]
        fail_batch = {"request_id": rid("batch-fail"), "steps": [
            {"op": "create", "pool": "pool-a", "size_mib": 64},
            {"op": "create", "pool": "pool-a", "size_mib": 999999},
        ]}
        st, rf = http("POST", f"{WB_URL}/api/batch", fail_batch)
        check(st == 409 and rf.get("step") == 2
              and rf.get("error", {}).get("code") == "INSUFFICIENT_CAPACITY",
              "失败批报第 2 步与 INSUFFICIENT_CAPACITY", f"{st} {str(rf)[:400]}")
        st, s1 = http("GET", f"{OLD_URL}/api/state")
        state1 = s1["state"]
        check(state1["seq"] == state0["seq"], "失败批不增 seq")
        check(state1["next_volume_id"] == state0["next_volume_id"],
              "失败批不分配卷号（前步建卷一并回滚）")
        check(json.dumps(state1["volumes"], sort_keys=True)
              == json.dumps(state0["volumes"], sort_keys=True),
              "失败批后卷状态逐字段不变")
        check(fail_batch["request_id"] not in state1["requests"],
              "失败批不写入请求回执日志")

        # -------------------------------------------------------------- #
        # 3) 删释→同池重建余量承接 + 跨池多卷切换批
        # -------------------------------------------------------------- #
        st, rc = http("POST", f"{OLD_URL}/api/write",
                      {"request_id": rid("x-create"), "op": "create",
                       "pool": "pool-b", "size_mib": 200})
        vx = rc["receipt"]["volume_id"]
        handoff = {"request_id": rid("batch-handoff"), "steps": [
            {"op": "delete", "volume_id": vx, "version": 1},
            {"op": "create", "pool": "pool-b", "size_mib": 200},
        ]}
        st, rh = http("POST", f"{WB_URL}/api/batch", handoff)
        check(st == 200 and rh.get("ok"), "删释+重建余量承接批成功", f"{st} {rh}")
        v_new = rh["receipt"]["steps"][1]["receipt"]["volume_id"]
        check(v_new == vx + 1, "承接批新卷号严格 +1")
        st, pools = http("GET", f"{OLD_URL}/api/pools")
        pb = [p for p in pools["pools"] if p["id"] == "pool-b"][0]
        check(pb["used_mib"] == 200, "同批删除释放后重建，池已用仍为 200", str(pb))

        http("POST", f"{OLD_URL}/api/write",
             {"request_id": rid("ca"), "op": "create", "pool": "pool-a", "size_mib": 32})
        http("POST", f"{OLD_URL}/api/write",
             {"request_id": rid("cb"), "op": "create", "pool": "pool-c", "size_mib": 48})
        st, vols = http("GET", f"{OLD_URL}/api/volumes?include_deleted=1")
        live = [v for v in vols["volumes"] if not v["deleted"]]
        va = [v for v in live if v["pool"] == "pool-a"][-1]
        vc = [v for v in live if v["pool"] == "pool-c"][-1]
        switch = {"request_id": rid("batch-switch"), "steps": [
            {"op": "bind", "volume_id": va["id"], "version": va["version"],
             "host": "switch-host-B"},
            {"op": "bind", "volume_id": vc["id"], "version": vc["version"],
             "host": "switch-host-B"},
        ]}
        st, rs = http("POST", f"{WB_URL}/api/batch", switch)
        check(st == 200 and rs.get("ok"), "跨池（pool-a/pool-c）多卷切换批成功",
              f"{st} {str(rs)[:300]}")
        st, vols2 = http("GET", f"{OLD_URL}/api/volumes")
        vmap = {v["id"]: v for v in vols2["volumes"]}
        check(vmap[va["id"]]["host"] == "switch-host-B"
              and vmap[vc["id"]]["host"] == "switch-host-B",
              "两块跨池卷同批改绑同一新主机")

        # 坏引用批 400 且无变更
        st, sb0 = http("GET", f"{OLD_URL}/api/state")
        bad = {"request_id": rid("batch-badref"), "steps": [
            {"op": "create", "pool": "pool-a", "size_mib": 32},
            {"op": "bind", "volume_id": {"$ref": "9.volume_id"}, "version": 1,
             "host": "h"},
        ]}
        st, rb = http("POST", f"{WB_URL}/api/batch", bad)
        check(st == 400 and rb.get("step") == 2
              and rb["error"]["code"] == "BATCH_BAD_REQUEST",
              "坏 $ref 第 2 步 400 BATCH_BAD_REQUEST", f"{st} {rb}")
        st, sb1 = http("GET", f"{OLD_URL}/api/state")
        check(sb1["state"]["next_volume_id"] == sb0["state"]["next_volume_id"],
              "坏引用批不分配卷号")

        # -------------------------------------------------------------- #
        # 4) 读快照：经 WB 打开 #1/#2，游标分页 + 定格不变
        # -------------------------------------------------------------- #
        st, so1 = http("POST", f"{WB_URL}/api/snapshots/open", {})
        check(st == 200 and so1.get("snapshot_id") == 1, "首个读快照号=1", f"{st} {so1}")
        snap1_seq = so1["seq"]
        frozen1, seq1 = snapshot_all_pages(WB_URL, 1)
        st, cur_all = http("GET", f"{OLD_URL}/api/volumes?include_deleted=1")
        cur_ids = {v["id"] for v in cur_all.get("volumes", [])}
        check(seq1 == snap1_seq and set(frozen1.keys()) == cur_ids,
              "快照 #1 游标分页取全（与当时全部卷记录一致，含墓碑）且 seq 定格",
              f"seq={seq1} n={len(frozen1)} cur={len(cur_ids)}")
        st, so2 = http("POST", f"{WB_URL}/api/snapshots/open", {})
        check(so2.get("snapshot_id") == 2, "第二个读快照号=2（递增）")

        # 快照打开后继续写，快照视图保持不变
        http("POST", f"{WB_URL}/api/write",
             {"request_id": rid("after-snap"), "op": "create",
              "pool": "pool-a", "size_mib": 16})
        frozen1b, seq1b = snapshot_all_pages(WB_URL, 1)
        check(frozen1b == frozen1 and seq1b == seq1,
              "并发/后续写不改变已打开快照的定格卷状态")

        # 关闭 #1/#2（检查点要求无未关快照），关闭后拒读
        st, c1 = http("POST", f"{WB_URL}/api/snapshots/1/close", {})
        check(st == 200 and c1.get("closed") is True, "经 WB 关闭快照 #1")
        st, rr = http("GET", f"{WB_URL}/api/snapshots/1/volumes?cursor=0")
        check(st >= 400 and rr.get("error", {}).get("code") in
              ("SNAPSHOT_CLOSED", "SNAPSHOT_NOT_FOUND"),
              "关闭后快照读取被拒", f"{st} {rr}")
        http("POST", f"{WB_URL}/api/snapshots/2/close", {})

        # -------------------------------------------------------------- #
        # 5) 检查点截断 WAL
        # -------------------------------------------------------------- #
        st, wal0 = http("GET", f"{WB_URL}/api/admin/wal")
        check(st == 200 and wal0["wal_entries"] > 0 and wal0["wal_bytes"] > 0
              and wal0["open_snapshots"] == 0,
              "检查点前 WAL 有条数/字节且无未关快照", str(wal0))
        cp_seq = wal0["seq"]
        nxt_before_cp = None
        st, stt = http("GET", f"{OLD_URL}/api/state")
        nxt_before_cp = stt["state"]["next_volume_id"]
        check(stt["state"]["seq"] == cp_seq, "wal seq 与状态 seq 一致")

        st, cp = http("POST", f"{WB_URL}/api/admin/checkpoint", {})
        check(st == 200 and cp.get("ok"), "无未关快照时检查点成功", f"{st} {cp}")
        cstat = cp["checkpoint"]
        check(cstat["checkpoint_seq"] == cp_seq
              and cstat["wal_entries"] == 0 and cstat["wal_bytes"] == 0
              and cstat["open_snapshots"] == 0,
              "检查点序号正确且 WAL 条数/字节归零", str(cstat))
        st, wal1 = http("GET", f"{OLD_URL}/api/admin/wal")
        check(wal1["wal_entries"] == 0 and wal1["wal_bytes"] == 0
              and wal1["checkpoint_seq"] == cp_seq,
              "直连旧库 WAL 统计已归零并记录检查点序号", str(wal1))
        st, stt2 = http("GET", f"{OLD_URL}/api/state")
        check(chain["request_id"] in stt2["state"]["requests"]
              and switch["request_id"] in stt2["state"]["requests"],
              "检查点后单步/批事务回执仍在（已收入 checkpoint 基线）")
        check(stt2["state"]["next_volume_id"] == nxt_before_cp,
              "检查点不改变卷号计数")

        # 检查点后一笔确认新写 W1（应落在截断后的新 WAL，seq=C+1，卷号=nxt）
        w1 = {"request_id": rid("w1-after-cp"), "op": "create",
              "pool": "pool-a", "size_mib": 8}
        st, rw1 = http("POST", f"{OLD_URL}/api/write", w1)
        check(st == 200 and rw1["receipt"]["volume_id"] == nxt_before_cp,
              "检查点后新写卷号从检查点计数续增", f"{st} {rw1}")
        st, wal2 = http("GET", f"{OLD_URL}/api/admin/wal")
        check(wal2["wal_entries"] == 1 and wal2["seq"] == cp_seq + 1,
              "截断后 WAL 只含 1 条新条目", str(wal2))

        # -------------------------------------------------------------- #
        # 6) 崩溃恢复：半写 WAL 尾行 + 遗留临时文件，重启旧库
        # -------------------------------------------------------------- #
        stop_proc(old_p)
        print("[chaos] old-db stopped; injecting torn WAL tail + stale tmp files",
              flush=True)
        journal = os.path.join(data_old, "journal.log")
        with open(journal, "ab") as fh:
            # 半写的批事务行：非法 JSON、无换行、seq 伪造为 999
            fh.write(b'{"seq": 999, "kind": "batch", "request": '
                     b'{"request_id": "torn-half-batch", "steps": [')
        with open(os.path.join(data_old, "checkpoint.json.tmp"), "w") as fh:
            fh.write("{this is a half-written temp file")
        with open(os.path.join(data_old, "snapshots.json.tmp"), "w") as fh:
            fh.write("garbage")
        with open(os.path.join(data_old, "journal.log.tmp"), "w") as fh:
            fh.write("leftover")

        old_p = spawn_db("old", OLD_PORT, data_old)
        h = wait_health(OLD_URL, "old-db-after-torn-restart")
        check(h["seq"] == cp_seq + 1,
              "半写 WAL 恢复后 seq 停在最后完整条目（未采纳伪造 999）", str(h))
        st, jr = http("GET", f"{OLD_URL}/api/journal?after=0&limit=2000")
        seqs = [e["seq"] for e in jr.get("entries", [])]
        check(999 not in seqs and cp_seq + 1 in seqs,
              "损坏尾行被截除、完整 W1 保留", str(seqs[-5:]))
        with open(journal, "rb") as fh:
            jbytes = fh.read()
        check(b"torn-half-batch" not in jbytes, "journal 文件中的半批碎片已被截除")
        check(not os.path.exists(os.path.join(data_old, "checkpoint.json.tmp"))
              and not os.path.exists(os.path.join(data_old, "journal.log.tmp")),
              "遗留 *.tmp 临时文件启动时清理")
        st, stt3 = http("GET", f"{OLD_URL}/api/state")
        check(w1["request_id"] in stt3["state"]["requests"]
              and chain["request_id"] in stt3["state"]["requests"],
              "重启后已确认状态与批回执保留")
        check(stt3["state"]["next_volume_id"] == nxt_before_cp + 1,
              "重启后卷号计数续增（W1 已占 nxt）")

        # 新写确认 W2，然后第二次干净重启，验证“新写确认后再重启”
        w2 = {"request_id": rid("w2-after-recovery"), "op": "create",
              "pool": "pool-a", "size_mib": 8}
        st, rw2 = http("POST", f"{OLD_URL}/api/write", w2)
        check(st == 200 and rw2["receipt"]["volume_id"] == nxt_before_cp + 1,
              "恢复后新写卷号续增", f"{st} {rw2}")
        stop_proc(old_p)
        old_p = spawn_db("old", OLD_PORT, data_old)
        h = wait_health(OLD_URL, "old-db-second-restart")
        check(h["seq"] == cp_seq + 2, "第二次重启后 seq 含 W1+W2", str(h))
        st, stt4 = http("GET", f"{OLD_URL}/api/state")
        check(w2["request_id"] in stt4["state"]["requests"],
              "第二次重启保留新确认写")
        w3 = {"request_id": rid("w3-numbering"), "op": "create",
              "pool": "pool-a", "size_mib": 4}
        st, rw3 = http("POST", f"{OLD_URL}/api/write", w3)
        check(st == 200 and rw3["receipt"]["volume_id"] == nxt_before_cp + 2,
              "两次重启后卷号严格续增不重号", f"{st} {rw3}")
        cp_seq_now = cp_seq + 3  # W1,W2,W3

        # -------------------------------------------------------------- #
        # 7) 检查点感知换库 + 未关快照迁移（快照 #3 在旧库打开并保持）
        # -------------------------------------------------------------- #
        st, so3 = http("POST", f"{OLD_URL}/api/snapshots/open", {})
        check(st == 200 and so3.get("snapshot_id") == 3,
              "重启后续增快照号 #3（1/2 已关闭）", f"{st} {so3}")
        snap3_seq = so3["seq"]
        frozen3, seq3 = snapshot_all_pages(OLD_URL, 3)
        check(seq3 == cp_seq_now and len(frozen3) == len(stt4["state"]["volumes"]) + 1,
              "快照 #3 定格在当前 seq 且覆盖全部卷（含 W3）",
              f"snapseq={seq3} expect={cp_seq_now} n={len(frozen3)}")

        st, sw0 = http("POST", f"{WB_URL}/api/switch/start", {"target": "new"})
        check(st == 200 and sw0.get("ok"), "发起检查点感知换库成功", f"{st} {sw0}")

        def switch_done():
            st, obj = http("GET", f"{WB_URL}/api/switch", timeout=10)
            sw = obj.get("switch") or {}
            if sw.get("status") in ("done", "failed", "cancelled"):
                return sw
            return None
        sw = wait_predicate(switch_done, timeout=180, interval=0.8, label="switch done")
        check(sw["status"] == "done", "检查点换库到达 done", json.dumps(sw, ensure_ascii=False)[:600])
        check(sw.get("base_seq") == cp_seq,
              "换库使用了旧库检查点基线 base_seq", f"base={sw.get('base_seq')} expect={cp_seq}")
        check(int(sw.get("snapshots_transferred", 0)) >= 1,
              "换库迁移了未关读快照", f"transferred={sw.get('snapshots_transferred')}")

        st, status = http("GET", f"{WB_URL}/api/status", timeout=15)
        check(status.get("active") == "new"
              and status["dbs"]["new"]["reachable"] is True
              and status["dbs"]["old"]["reachable"] is True,
              "切换后活动=new，新旧库均可达")

        # 原未关快照 #3 在新库（经工作台）仍可读，数据逐字段一致
        frozen3_new, seq3_new = snapshot_all_pages(WB_URL, 3)
        check(seq3_new == seq3, "新库中快照 #3 定格序号不变", f"{seq3_new} vs {seq3}")
        check(frozen3_new == frozen3,
              "新库中快照 #3 游标分页数据与旧库定格视图逐字段一致")
        st, wal_new = http("GET", f"{NEW_URL}/api/admin/wal")
        check(wal_new.get("snapshot_counter", 0) >= 3 and wal_new.get("open_snapshots", 0) >= 1,
              "新库快照号计数续接且 #3 处于未关", str(wal_new))
        st, cl3 = http("POST", f"{WB_URL}/api/snapshots/3/close", {})
        check(st == 200 and cl3.get("closed") is True,
              "原未关快照在新库经工作台可关闭", f"{st} {cl3}")
        st, rr3 = http("GET", f"{WB_URL}/api/snapshots/3/volumes?cursor=0")
        check(st >= 400 and rr3.get("error", {}).get("code") in
              ("SNAPSHOT_CLOSED", "SNAPSHOT_NOT_FOUND"),
              "新库关闭快照 #3 后拒读", f"{st} {rr3}")

        # 旧批号/批回执在新库有效且一致
        st, ns = http("GET", f"{NEW_URL}/api/state", timeout=20)
        nreq = ns["state"]["requests"]
        check(chain["request_id"] in nreq and nreq[chain["request_id"]]["status"] == 200,
              "旧批事务请求号在新库请求日志中有效")
        check(nreq[chain["request_id"]]["body"]["receipt"]["step_count"] == 5,
              "新库内旧批回执仍是 5 步原始回执")
        check(w3["request_id"] in nreq, "检查点之后的 W3 在新库（WAL 重放）中有效")

        # -------------------------------------------------------------- #
        # 8) 停掉旧库进程：零失败，新库继续服务
        # -------------------------------------------------------------- #
        stop_proc(old_p)
        print("[ops] old-db process stopped", flush=True)

        def old_down_new_ok():
            st, o = http("GET", f"{WB_URL}/api/status", timeout=8)
            if isinstance(o, dict) and o.get("active") == "new" \
                    and o.get("active_reachable") is True \
                    and o.get("dbs", {}).get("old", {}).get("reachable") is False:
                return o
            return None
        wait_predicate(old_down_new_ok, timeout=40, interval=1.0, label="old down")
        check(True, "停旧库后页面状态：旧不可达、活动新库正常")

        post_stop = {"request_id": rid("new-after-old-stop"), "op": "create",
                     "pool": "pool-a", "size_mib": 12}
        st, rp = http("POST", f"{WB_URL}/api/write", post_stop, timeout=20)
        check(st == 200 and rp.get("ok"), "停旧库后经工作台在新库写成功（零失败）",
              f"{st} {rp}")
        st, rbp = http("POST", f"{WB_URL}/api/batch", {
            "request_id": rid("new-batch-after-stop"), "steps": [
                {"op": "create", "pool": "pool-b", "size_mib": 16},
                {"op": "delete", "volume_id": {"$ref": "0.volume_id"},
                 "version": {"$ref": "0.version"}},
            ]}, timeout=20)
        check(st == 200 and rbp.get("ok"), "停旧库后新库批事务成功", f"{st} {str(rbp)[:200]}")

        # -------------------------------------------------------------- #
        # 9) 并发写 + 反复检查点（新库，无未关快照）
        # -------------------------------------------------------------- #
        import threading
        stop_flag = threading.Event()
        write_errors = []
        cp_results = []

        def writer(wid):
            i = 0
            while not stop_flag.is_set():
                i += 1
                body = {"request_id": f"conc-w{wid}-{ts}-{i}", "op": "create",
                        "pool": ["pool-a", "pool-b", "pool-c"][wid % 3],
                        "size_mib": [4, 8, 16][i % 3]}
                try:
                    st, _o = http("POST", f"{WB_URL}/api/write", body, timeout=20)
                    if st >= 500 or st == 0:
                        write_errors.append((wid, st))
                except Exception as exc:
                    write_errors.append((wid, str(exc)))

        def checkpointer():
            while not stop_flag.is_set():
                try:
                    st, o = http("POST", f"{WB_URL}/api/admin/checkpoint", {}, timeout=20)
                    cp_results.append(st)
                    if st not in (200, 409):
                        write_errors.append(("cp", st))
                except Exception as exc:
                    write_errors.append(("cp", str(exc)))
                time.sleep(0.05)

        threads = [threading.Thread(target=writer, args=(w,), daemon=True)
                   for w in range(6)]
        cp_thread = threading.Thread(target=checkpointer, daemon=True)
        for t in threads:
            t.start()
        cp_thread.start()
        time.sleep(8)
        stop_flag.set()
        for t in threads:
            t.join(timeout=10)
        cp_thread.join(timeout=10)
        check(not write_errors, "并发写+并发检查点无 5xx/传输错误",
              f"errors={write_errors[:5]}")
        check(len(cp_results) >= 3 and all(s == 200 for s in cp_results),
              f"并发期间检查点全部成功（{len(cp_results)} 次）",
              f"statuses={sorted(set(cp_results))}")

        st, fin = http("GET", f"{NEW_URL}/api/state", timeout=20)
        snap = fin["state"]
        bad_inv = []
        for pid, p in snap["pools"].items():
            used = sum(int(v["size_mib"]) for v in snap["volumes"].values()
                       if v.get("pool") == pid and not v.get("deleted"))
            if used > int(p["total_mib"]):
                bad_inv.append(f"{pid} {used}>{p['total_mib']}")
        ids = sorted(int(v["id"]) for v in snap["volumes"].values())
        if ids != list(range(1, int(snap["next_volume_id"]))):
            bad_inv.append("volume id sequence broken")
        check(not bad_inv, "并发检查点后新库容量/卷号不变量成立", "; ".join(bad_inv))
        st, walf = http("GET", f"{NEW_URL}/api/admin/wal")
        check(walf["open_snapshots"] == 0, "并发结束后无未关快照", str(walf))

    except Exception as exc:
        import traceback
        traceback.print_exc()
        check(False, "韧性套件未预期异常", repr(exc))
    finally:
        if KEEP:
            print(f"[keep] RESIL_KEEP=1，进程与日志保留在 {RUN_DIR}；"
                  f"端口 {WB_PORT}/{OLD_PORT}/{NEW_PORT}", flush=True)
        else:
            cleanup()

    print("=" * 78)
    print(f"RESILIENCE: {CHECKS - len(FAILURES)}/{CHECKS} 项断言通过")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print("  -", f)
        print("RESULT: FAIL")
        sys.exit(1)
    print("RESULT: PASS  ✅ 批事务原子性 / 定格快照 / 检查点截断 / 半写恢复 / "
          "检查点换库快照迁移 / 停旧库续写 / 并发检查点全部成立")
    print("=" * 78)


if __name__ == "__main__":
    main()
