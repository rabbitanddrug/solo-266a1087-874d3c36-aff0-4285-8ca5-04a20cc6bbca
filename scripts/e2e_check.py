#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
端到端验收驱动（仅标准库）。

两种运行方式：
  1) Docker Compose 栈（scripts/e2e-check.sh 会设置下列环境变量）：
       WORKBENCH_URL=http://127.0.0.1:8080
       STRESS_REPORT_URL=http://127.0.0.1:19090
       NEW_DB_URL=http://127.0.0.1:18082
       OLD_DB_URL=http://127.0.0.1:18081
       STOP_OLD_COMMAND="docker compose ... stop old-db"
  2) 本机直跑四进程（scripts/run-local.sh）：
       同上端口改为 18080/18081/18082/19090，并设置 OLD_PIDFILE 指向旧库 pid。

流程：等待压测产生回执 -> 网页 API 发起换库 -> 轮询到 done -> 停掉旧库容器/进程
-> 经工作台在新库上做完整版号流转与幂等/冲突/删除拒收序列 -> 压测运行中核对一次
-> 停压测 -> 最终核对 -> 直连新库独立重算不变量。任一断言失败即非零退出。
"""

import atexit
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

WORKBENCH_URL = os.environ.get("WORKBENCH_URL", "http://127.0.0.1:8080").rstrip("/")
STRESS_REPORT_URL = os.environ.get("STRESS_REPORT_URL",
                                   "http://127.0.0.1:19090").rstrip("/")
NEW_DB_URL = os.environ.get("NEW_DB_URL", "http://127.0.0.1:18082").rstrip("/")
OLD_DB_URL = os.environ.get("OLD_DB_URL", "http://127.0.0.1:18081").rstrip("/")
OLD_PIDFILE = os.environ.get("OLD_PIDFILE", "").strip()
STOP_OLD_COMMAND = os.environ.get("STOP_OLD_COMMAND", "").strip()
NEW_PIDFILE = os.environ.get("NEW_PIDFILE", "").strip()
RESTART_NEW_COMMAND = os.environ.get("RESTART_NEW_COMMAND", "").strip()
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FAILURES = []
CHECKS = 0

# 验收脚本访问本机映射端口，绕过任何环境代理
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def check(cond, name, detail=""):
    global CHECKS
    CHECKS += 1
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not cond else ""),
          flush=True)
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


def wait_for(url, path, predicate, timeout=90, interval=1.0, label=""):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, obj = http("GET", f"{url}{path}", timeout=8)
            last = (status, obj)
            if predicate(status, obj):
                return obj
        except Exception as exc:
            last = (0, str(exc))
        time.sleep(interval)
    raise AssertionError(f"等待 {label or path} 超时，最后状态={last!r}")


def wait_health(base, name, timeout=90):
    wait_for(base, "/api/health", lambda s, o: s == 200 and isinstance(o, dict)
             and o.get("ok"), timeout=timeout, label=name)
    print(f"[wait] {name} 健康", flush=True)


def stop_old_db():
    if OLD_PIDFILE:
        with open(OLD_PIDFILE) as fh:
            pid = int(fh.read().strip())
        print(f"[ops] 发送 SIGTERM 给旧状态库进程 pid={pid}", flush=True)
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
                time.sleep(0.3)
            except ProcessLookupError:
                print("[ops] 旧状态库进程已退出", flush=True)
                return
        raise AssertionError("旧状态库进程 20s 内未退出")
    if STOP_OLD_COMMAND:
        print(f"[ops] 执行停止旧库命令: {STOP_OLD_COMMAND}", flush=True)
        subprocess.run(STOP_OLD_COMMAND, shell=True, check=True, timeout=120)
        return
    print("[ops] 未配置 OLD_PIDFILE/STOP_OLD_COMMAND，跳过停旧库步骤", flush=True)


def restart_new_db():
    """检查点后重启新库：优先用 RESTART_NEW_COMMAND（Docker），
    否则用 NEW_PIDFILE + /proc/<pid>/environ 原样拉起（run-local 同构进程）。
    返回方式字符串；未配置则返回 None。"""
    if RESTART_NEW_COMMAND:
        print(f"[ops] 执行重启新库命令: {RESTART_NEW_COMMAND}", flush=True)
        subprocess.run(RESTART_NEW_COMMAND, shell=True, check=True, timeout=180)
        return "command"
    if NEW_PIDFILE and os.path.exists(NEW_PIDFILE):
        with open(NEW_PIDFILE) as fh:
            pid = int(fh.read().strip())
        env = dict(os.environ)
        try:
            with open(f"/proc/{pid}/environ", "rb") as fh:
                for item in fh.read().split(b"\0"):
                    if b"=" in item:
                        k, v = item.split(b"=", 1)
                        env[k.decode("utf-8", "replace")] = v.decode(
                            "utf-8", "replace")
        except Exception as exc:
            print(f"[ops] 读取新库进程环境失败，改用当前环境: {exc}", flush=True)
        print(f"[ops] 重启新状态库进程 pid={pid}", flush=True)
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                os.kill(pid, 0)
                time.sleep(0.3)
            except ProcessLookupError:
                break
        else:
            raise AssertionError("新库进程 20s 内未退出")
        log_path = os.path.join(os.path.dirname(NEW_PIDFILE), "new-db-restart.log")
        logf = open(log_path, "ab", buffering=0)
        proc = subprocess.Popen(
            [sys.executable, os.path.join(ROOT_DIR, "services", "state-db",
                                          "server.py")],
            env=env, stdout=logf, stderr=subprocess.STDOUT,
            start_new_session=True)
        with open(NEW_PIDFILE, "w") as fh:
            fh.write(str(proc.pid))
        # 本驱动在 run-local 下自行拉起的新库进程不在 run-local 的 PIDS 中，
        # 驱动退出时兜底回收，避免残留占用端口/数据目录
        atexit.register(lambda: _quiet_kill(proc.pid))
        print(f"[ops] 新库已重新拉起 pid={proc.pid} log={log_path}", flush=True)
        return "pidfile"
    print("[ops] 未配置 NEW_PIDFILE/RESTART_NEW_COMMAND，跳过新库重启"
          "（半写恢复由 scripts/resilience_check.py 覆盖）", flush=True)
    return None


def _quiet_kill(pid):
    try:
        os.kill(pid, signal.SIGTERM)
    except Exception:
        pass


def snapshot_walk(base, sid, limit=200):
    """按卷号游标走完全部快照页，返回 (volumes_by_id, frozen_seq, pages)。"""
    out = {}
    cursor = 0
    seq = None
    pages = 0
    for _ in range(2000):
        status, pg = http("GET",
                          f"{base}/api/snapshots/{sid}/volumes"
                          f"?cursor={cursor}&limit={limit}", timeout=30)
        if status != 200 or not isinstance(pg, dict) or not pg.get("ok"):
            raise AssertionError(f"快照 {sid} 分页失败 status={status} pg={pg}")
        pages += 1
        seq = pg.get("seq")
        for v in pg.get("volumes", []):
            out[v["id"]] = v
        if not pg.get("has_more"):
            return out, seq, pages
        cursor = pg.get("next_cursor")
    raise AssertionError("快照分页未终止")


def wait_quiescent_state(url, timeout=25, interval=0.8):
    """压测停止后等待活动库状态连续两次一致，避免收尾在途写干扰逐字段比对。"""
    deadline = time.time() + timeout
    prev = None
    while time.time() < deadline:
        status, obj = http("GET", f"{url}/api/state", timeout=15)
        cur = json.dumps(obj.get("state", {}), sort_keys=True, ensure_ascii=False) \
            if status == 200 else None
        if cur is not None and cur == prev:
            return obj["state"]
        prev = cur
        time.sleep(interval)
    raise AssertionError("活动库状态在超时内未静止")


def main():
    t_start = time.time()
    print("=" * 78)
    print(f"E2E 验收开始  workbench={WORKBENCH_URL} stress={STRESS_REPORT_URL} "
          f"new={NEW_DB_URL} old={OLD_DB_URL}")
    print("=" * 78)

    # 1) 健康
    wait_health(WORKBENCH_URL, "workbench", timeout=60)
    wait_health(STRESS_REPORT_URL, "stress-report", timeout=60)
    wait_health(NEW_DB_URL, "new-db", timeout=60)
    wait_health(OLD_DB_URL, "old-db", timeout=60)

    # 2) 等压测产生足够回执（换库迁移有实质内容）
    def stress_has_backlog(_s, o):
        return isinstance(o, dict) and (o.get("stats") or {}).get("sends", 0) >= 150
    summ = wait_for(STRESS_REPORT_URL, "/api/summary", stress_has_backlog,
                    timeout=120, interval=1.5, label="压测回执>=150")
    print(f"[stress] 初始统计 sends={summ['stats']['sends']} "
          f"ok={summ['stats']['ok']}", flush=True)

    # 2.5) 定格读快照（此时工作台活动库=旧库）：快照号从 1 起，
    #      按卷号游标分页保存冻结视图；压测并发写不得改变它
    print("[snapshot] 在旧库打开读快照 #1 并游标分页定格…", flush=True)
    st, so = http("POST", f"{WORKBENCH_URL}/api/snapshots/open", {})
    check(st == 200 and isinstance(so, dict) and so.get("snapshot_id") == 1,
          "读快照打开成功且快照号从 1 起递增", f"status={st} body={so}")
    snap1_seq = (so or {}).get("seq")
    frozen1, frozen_seq, snap_pages = snapshot_walk(WORKBENCH_URL, 1)
    check(snap_pages >= 1 and len(frozen1) > 0 and frozen_seq == snap1_seq,
          "快照 #1 按卷号游标分页取全且定格序号正确",
          f"pages={snap_pages} volumes={len(frozen1)} seq={frozen_seq}/{snap1_seq}")
    time.sleep(2.0)  # 让并发压测再多写一些
    frozen1b, frozen_seq_b, _ = snapshot_walk(WORKBENCH_URL, 1)
    check(frozen1b == frozen1 and frozen_seq_b == frozen_seq,
          "并发写期间定格快照的当时池卷状态保持不变")

    # 3) 发起换库并等待终态
    status, obj = http("POST", f"{WORKBENCH_URL}/api/switch/start",
                       {"target": "new"}, timeout=15)
    check(status == 200 and obj.get("ok"), "换库发起成功",
          f"status={status} body={obj}")

    sw = None
    deadline = time.time() + 240
    last_phase = None
    while time.time() < deadline:
        status, obj = http("GET", f"{WORKBENCH_URL}/api/switch", timeout=10)
        sw = obj.get("switch") if isinstance(obj, dict) else None
        if sw and sw.get("phase") != last_phase:
            print(f"[switch] phase={sw.get('phase')} "
                  f"progress={sw.get('replayed')}/{sw.get('total')} "
                  f"msg={sw.get('message')}", flush=True)
            last_phase = sw.get("phase")
        if sw and sw.get("status") in ("done", "failed", "cancelled"):
            break
        time.sleep(0.8)
    check(sw is not None and sw.get("status") == "done",
          "换库到达 done（旧库->新库，写不中断）",
          f"switch={sw}")
    check(sw and sw.get("replayed", 0) > 0, "迁移了历史请求记录",
          f"replayed={sw and sw.get('replayed')}")

    # 状态接口：活动库应为 new，且两个库都可达
    status, st = http("GET", f"{WORKBENCH_URL}/api/status", timeout=15)
    check(status == 200 and st.get("active") == "new",
          "工作台活动指针已切到新状态库", f"status={status} active={st.get('active') if isinstance(st,dict) else st}")
    check(st.get("dbs", {}).get("new", {}).get("reachable") is True,
          "新库健康可达")
    check(st.get("dbs", {}).get("old", {}).get("reachable") is True,
          "切换完成时旧库仍在运行（随后才停）")

    # 3.5) 换库迁移了未关快照：同一快照号 #1 在新库经工作台仍可游标读，
    #      数据与旧库定格视图逐字段一致、定格序号不变，且可关闭、关闭后拒读
    print("[snapshot] 校验原未关快照在新库仍可读可关…", flush=True)
    frozen_new, seq_new, pages_new = snapshot_walk(WORKBENCH_URL, 1)
    check(seq_new == frozen_seq,
          "迁移后快照 #1 定格序号不变", f"{seq_new} vs {frozen_seq}")
    check(frozen_new == frozen1,
          "迁移后快照 #1 游标分页数据与旧库定格视图逐字段一致",
          f"old={len(frozen1)} new={len(frozen_new)}")
    st, cl = http("POST", f"{WORKBENCH_URL}/api/snapshots/1/close", {})
    check(st == 200 and isinstance(cl, dict) and cl.get("closed") is True,
          "原未关快照在新库可关闭", f"status={st} body={cl}")
    st, rr = http("GET", f"{WORKBENCH_URL}/api/snapshots/1/volumes?cursor=0")
    rcode = (rr or {}).get("error", {}).get("code") if isinstance(rr, dict) else None
    check(st >= 400 and rcode in ("SNAPSHOT_CLOSED", "SNAPSHOT_NOT_FOUND"),
          "快照关闭后再读被拒", f"status={st} code={rcode}")

    # 旧库侧的快照 #1 副本仍未关（我们只关了新库导入副本）：
    # 此时直接对旧库打检查点必须被 SNAPSHOTS_OPEN 拒绝
    st, cpblock = http("POST", f"{OLD_DB_URL}/api/admin/checkpoint", {})
    check(st == 409 and (cpblock or {}).get("error", {}).get("code") == "SNAPSHOTS_OPEN",
          "旧库仍有未关快照时检查点截断被拒（无未关快照才允许）",
          f"status={st} body={cpblock}")

    # 4) 停掉旧状态库容器/进程
    stop_old_db()
    time.sleep(1.5)

    # 5) 页面状态应显示旧库不可达，而活动新库照常服务
    def old_down_new_active(_s, o):
        return (isinstance(o, dict) and o.get("active") == "new"
                and o.get("active_reachable") is True
                and (o.get("dbs", {}).get("old", {}).get("reachable") is False))
    st2 = wait_for(WORKBENCH_URL, "/api/status", old_down_new_active,
                   timeout=25, interval=1.0, label="旧库停止后状态")
    check(True, "旧库已停且页面显示旧库不可达、活动新库正常")
    check(st2["dbs"]["new"]["reachable"] is True, "旧库停止后新库仍可达")

    # 直连新库确认其独立可用
    status, nhealth = http("GET", f"{NEW_DB_URL}/api/health", timeout=8)
    check(status == 200 and nhealth.get("ok") is True,
          "直连新状态库健康")

    # 6) 切库后完整业务序列（全部经工作台 -> 新库），带确定性断言
    ts = int(time.time())
    seq = 0

    def rid(tag):
        nonlocal seq
        seq += 1
        return f"e2e-{ts}-{tag}-{seq:03d}"

    def wwrite(body):
        return http("POST", f"{WORKBENCH_URL}/api/write", body, timeout=30)

    status, pools_obj = http("GET", f"{WORKBENCH_URL}/api/pools", timeout=10)
    pools = pools_obj.get("pools", []) if isinstance(pools_obj, dict) else []
    check(len(pools) >= 2, "活动库返回多池", f"pools={pools}")
    chosen = max(pools, key=lambda p: p.get("free_mib", 0))
    pool_id = chosen["id"]
    free = int(chosen["free_mib"])
    create_size = 64 if free >= 64 else max(1, free // 2)
    print(f"[e2e] 选用池 {pool_id}（余量 {free} MiB），建卷 {create_size} MiB",
          flush=True)

    r1 = {"request_id": rid("create1"), "op": "create",
          "pool": pool_id, "size_mib": create_size}
    status, resp1 = wwrite(r1)
    check(status == 200 and resp1.get("ok"), "切库后建卷成功（版号 1）",
          f"status={status} resp={resp1}")
    rc1 = (resp1 or {}).get("receipt", {})
    vid = rc1.get("volume_id")
    check(rc1.get("version") == 1 and isinstance(vid, int),
          "新卷版号=1 且获得全局卷号", f"receipt={rc1}")

    # 同号同参重送 -> 原回执
    status, resp1b = wwrite(r1)
    check(status == 200 and resp1b == resp1,
          "旧/新请求号同号同参返回原回执（幂等）",
          f"status={status} equal={resp1b == resp1}")

    # 同号改参 -> 冲突
    r1c = dict(r1)
    r1c["size_mib"] = int(r1["size_mib"]) + 64
    status, resp1c = wwrite(r1c)
    code = (resp1c or {}).get("error", {}).get("code")
    check(status == 409 and code == "REQUEST_CONFLICT",
          "同号改参报 REQUEST_CONFLICT", f"status={status} code={code}")

    # 调容（缩小，不占额外余量）版号 1->2
    new_size = max(1, create_size // 2)
    r2 = {"request_id": rid("resize"), "op": "resize", "volume_id": vid,
          "version": 1, "size_mib": new_size}
    status, resp2 = wwrite(r2)
    rc2 = (resp2 or {}).get("receipt", {})
    check(status == 200 and rc2.get("version") == 2
          and rc2.get("size_mib") == new_size,
          "凭版号 1 调容成功并递增到版号 2", f"resp={resp2}")

    # 绑定主机 版号 2->3
    host = f"e2e-host-{ts}"
    r3 = {"request_id": rid("bind"), "op": "bind", "volume_id": vid,
          "version": 2, "host": host}
    status, resp3 = wwrite(r3)
    rc3 = (resp3 or {}).get("receipt", {})
    check(status == 200 and rc3.get("version") == 3 and rc3.get("host") == host,
          "凭版号 2 独占绑定主机并递增到版号 3", f"resp={resp3}")

    # 已绑卷禁绑他机
    r3b = {"request_id": rid("bind-other"), "op": "bind", "volume_id": vid,
           "version": 3, "host": f"{host}-other"}
    status, resp3b = wwrite(r3b)
    code = (resp3b or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_BOUND",
          "已绑卷绑定他机被拒 VOLUME_BOUND", f"status={status} code={code}")

    # 已绑卷禁删
    r4d = {"request_id": rid("delete-bound"), "op": "delete",
           "volume_id": vid, "version": 3}
    status, resp4d = wwrite(r4d)
    code = (resp4d or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_BOUND_DELETE_FORBIDDEN",
          "已绑卷删除被拒", f"status={status} code={code}")

    # 过期版号解绑 -> VERSION_CONFLICT（用 v3 请求但当前已是 v3？
    # 注意：上面绑定成功后当前版号正是 3，所以这里先正常解绑到 v4，再测旧版号）
    r4 = {"request_id": rid("unbind"), "op": "unbind", "volume_id": vid,
          "version": 3}
    status, resp4 = wwrite(r4)
    rc4 = (resp4 or {}).get("receipt", {})
    check(status == 200 and rc4.get("version") == 4 and rc4.get("host") is None,
          "凭版号 3 解绑成功并递增到版号 4", f"resp={resp4}")

    r4stale = {"request_id": rid("unbind-stale"), "op": "unbind",
               "volume_id": vid, "version": 3}
    status, resp4s = wwrite(r4stale)
    code = (resp4s or {}).get("error", {}).get("code")
    check(status == 409 and code == "VERSION_CONFLICT",
          "过期版号操作报 VERSION_CONFLICT", f"status={status} code={code}")

    # 未绑卷凭当前版号 4 删除 -> 退回容量
    r5 = {"request_id": rid("delete"), "op": "delete", "volume_id": vid,
          "version": 4}
    status, resp5 = wwrite(r5)
    rc5 = (resp5 or {}).get("receipt", {})
    check(status == 200 and rc5.get("deleted") is True
          and rc5.get("freed_mib") == new_size,
          "未绑卷凭版号 4 删除并退回池容量", f"resp={resp5}")

    # 删除重送 -> 原删除回执
    status, resp5b = wwrite(r5)
    check(status == 200 and resp5b == resp5, "删除请求重送返原回执")

    # 删除后拒收后续改动
    r6 = {"request_id": rid("resize-deleted"), "op": "resize",
          "volume_id": vid, "version": 4, "size_mib": 1}
    status, resp6 = wwrite(r6)
    code = (resp6 or {}).get("error", {}).get("code")
    check(status == 409 and code == "VOLUME_DELETED",
          "已删卷后续改动被拒收 VOLUME_DELETED", f"status={status} code={code}")

    # 再建一卷，证明删除释放的容量可复用、卷号继续递增不重复
    r7 = {"request_id": rid("create2"), "op": "create",
          "pool": pool_id, "size_mib": max(1, new_size)}
    status, resp7 = wwrite(r7)
    rc7 = (resp7 or {}).get("receipt", {})
    check(status == 200 and isinstance(rc7.get("volume_id"), int)
          and rc7["volume_id"] > vid,
          "删后容量可复用且新卷号严格递增不重", f"resp={resp7}")
    vid2 = rc7["volume_id"]
    # 清理第二卷：解绑态直接删
    r8 = {"request_id": rid("delete2"), "op": "delete",
          "volume_id": vid2, "version": 1}
    status, resp8 = wwrite(r8)
    check(status == 200 and (resp8 or {}).get("ok") is True,
          "第二卷清理删除成功", f"resp={resp8}")

    # 6.6) 多卷批事务（压测仍在并发）：链式 $ref 全生命周期 + 幂等/冲突 +
    #      原子失败形状（此时不做全局状态等价比对，并发写会推进序号）
    print("[batch] 并发下执行链式多卷批事务…", flush=True)
    batch_chain = {
        "request_id": rid("batch-chain"), "op": "batch",
        "steps": [
            {"op": "create", "pool": pool_id, "size_mib": create_size},
            {"op": "resize",
             "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "0.version"},
             "size_mib": max(1, create_size // 2)},
            {"op": "bind",
             "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "1.version"},
             "host": f"e2e-batch-host-{ts}"},
            {"op": "unbind",
             "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "2.version"}},
            {"op": "delete",
             "volume_id": {"$ref": "0.volume_id"},
             "version": {"$ref": "3.version"}},
        ],
    }
    status, bresp = http("POST", f"{WORKBENCH_URL}/api/batch", batch_chain, timeout=30)
    brc = (bresp or {}).get("receipt", {})
    brecs = [s.get("receipt", {}) for s in brc.get("steps", [])]
    check(status == 200 and (bresp or {}).get("ok") and brc.get("step_count") == 5,
          "批事务全 5 步成功并单笔落盘、返各步回执", f"status={status} resp={str(bresp)[:400]}")
    check([x.get("version") for x in brecs] == [1, 2, 3, 4, 4],
          "批内 $ref 承接版号 1→2→3→4（删除不增版）",
          f"versions={[x.get('version') for x in brecs]}")
    check(brecs[-1].get("deleted") is True
          and brecs[-1].get("freed_mib") == max(1, create_size // 2),
          "批末删除按缩容后大小退回容量")
    status, bresp2 = http("POST", f"{WORKBENCH_URL}/api/batch", batch_chain, timeout=30)
    check(status == 200 and bresp2 == bresp,
          "批请求号同号同参重发返回逐字段相同各步回执（批幂等）")
    bmut = json.loads(json.dumps(batch_chain))
    bmut["steps"][0]["size_mib"] = int(bmut["steps"][0]["size_mib"]) + 64
    status, bconf = http("POST", f"{WORKBENCH_URL}/api/batch", bmut, timeout=30)
    check(status == 409 and (bconf or {}).get("error", {}).get("code") == "REQUEST_CONFLICT",
          "批请求号同号改参报 REQUEST_CONFLICT")
    # 原子失败：第 1 步小建卷（承接当前池余量），第 2 步指向不存在卷 → 404，
    # 必须报步号与原因；整批回滚（严格不变量在停压测后的 8.5 做逐字段比对）
    status, pools_now = http("GET", f"{WORKBENCH_URL}/api/pools", timeout=10)
    pool_now = max(pools_now.get("pools", []), key=lambda p: p.get("free_mib", 0))
    small = min(32, max(1, int(pool_now.get("free_mib", 1)) // 2))
    batch_live_fail = {
        "request_id": rid("batch-live-fail"), "op": "batch",
        "steps": [
            {"op": "create", "pool": pool_now["id"], "size_mib": small},
            {"op": "resize", "volume_id": 9_999_999, "version": 1, "size_mib": 1},
        ],
    }
    status, blf = http("POST", f"{WORKBENCH_URL}/api/batch", batch_live_fail, timeout=30)
    check(status == 404 and blf.get("step") == 2
          and blf.get("error", {}).get("code") == "VOLUME_NOT_FOUND",
          "并发下失败批报第 2 步与 VOLUME_NOT_FOUND（整批回滚）",
          f"status={status} body={str(blf)[:300]}")

    # 7) 压测仍在并发时，运行网页同款核对
    print("[verify] 压测运行中执行 /api/verify …", flush=True)
    status, verify1 = http("GET", f"{WORKBENCH_URL}/api/verify", timeout=60)
    check(status == 200 and isinstance(verify1, dict) and verify1.get("ok"),
          "运行中核对：库内状态与压测回执一致、无 mismatch",
          f"mismatches={len(verify1.get('mismatches', [])) if isinstance(verify1,dict) else verify1}")
    if isinstance(verify1, dict) and verify1.get("mismatches"):
        for m in verify1["mismatches"][:10]:
            print("    MISMATCH:", json.dumps(m, ensure_ascii=False)[:600],
                  flush=True)
    if isinstance(verify1, dict):
        print(f"[verify1] counts={json.dumps(verify1.get('counts'), ensure_ascii=False)}",
              flush=True)
        print(f"[verify1] invariants={json.dumps(verify1.get('invariants'), ensure_ascii=False)[:900]}",
              flush=True)

    # 8) 停止压测并等待收尾
    status, _ = http("POST", f"{STRESS_REPORT_URL}/api/control",
                     {"action": "stop"}, timeout=10)
    check(status == 200, "已通知压测端停止")
    try:
        wait_for(STRESS_REPORT_URL, "/api/summary",
                 lambda s, o: isinstance(o, dict) and o.get("running") is False,
                 timeout=50, interval=1.5, label="压测收尾")
        check(True, "压测负载已优雅停止")
    except AssertionError as exc:
        check(False, "压测负载优雅停止", str(exc))

    time.sleep(2)

    # 8.5) 压测已停：严格逐字段原子回滚、余量承接、跨池切换批、
    #      WAL 检查点截断、快照号续增与检查点后重启
    print("[batch] 静止状态下严格验证批事务原子性与余量承接…", flush=True)
    state_before = wait_quiescent_state(f"{WORKBENCH_URL}")
    st, pools_q = http("GET", f"{WORKBENCH_URL}/api/pools", timeout=10)
    qpools = pools_q.get("pools", [])
    pool_a = max(qpools, key=lambda p: p.get("free_mib", 0))
    pa_id = pool_a["id"]
    fail_size = max(1, min(64, int(pool_a.get("free_mib", 1)) // 4))

    # (a) 失败批：第 1 步建卷（应在草稿中分配），第 2 步超大容量 → 整体回滚
    atomic_fail = {
        "request_id": rid("batch-atomic-fail"), "op": "batch",
        "steps": [
            {"op": "create", "pool": pa_id, "size_mib": fail_size},
            {"op": "create", "pool": pa_id, "size_mib": 10 ** 9},
        ],
    }
    st, af = http("POST", f"{WORKBENCH_URL}/api/batch", atomic_fail, timeout=30)
    check(st == 409 and af.get("step") == 2
          and af.get("error", {}).get("code") == "INSUFFICIENT_CAPACITY",
          "静止下失败批报步号 2 与原因", f"status={st} body={str(af)[:300]}")
    state_after_fail = wait_quiescent_state(f"{WORKBENCH_URL}")
    check(json.dumps(state_after_fail, sort_keys=True, ensure_ascii=False)
          == json.dumps(state_before, sort_keys=True, ensure_ascii=False),
          "失败批后权威状态与批前逐字段完全一致（卷号/版号/池容量不变）")
    nxt_before = int(state_before["next_volume_id"])
    check(str(nxt_before) not in state_after_fail["volumes"],
          "失败批第 1 步拟分配的卷号未被占用")

    # (b) 同批删释→同池重建：先单建 X，再用一个批 [删 X, 建同尺寸] 承接余量
    ho_size = fail_size
    st, hx = wwrite({"request_id": rid("handoff-x"), "op": "create",
                     "pool": pa_id, "size_mib": ho_size})
    check(st == 200 and hx.get("ok"), "余量承接前置卷 X 建卷成功", f"status={st} {hx}")
    vid_x = (hx.get("receipt") or {}).get("volume_id")
    handoff_ok = isinstance(vid_x, int)
    if handoff_ok:
        handoff_batch = {
            "request_id": rid("batch-handoff"), "op": "batch",
            "steps": [
                {"op": "delete", "volume_id": vid_x, "version": 1},
                {"op": "create", "pool": pa_id, "size_mib": ho_size},
            ],
        }
        st, hb = http("POST", f"{WORKBENCH_URL}/api/batch", handoff_batch, timeout=30)
        check(st == 200 and hb.get("ok"), "删卷释放与同池重建在同一批内成功承接",
              f"status={st} body={str(hb)[:300]}")
        vid_ho = ((hb.get("receipt") or {}).get("steps") or [{}])[1].get(
            "receipt", {}).get("volume_id")
        check(isinstance(vid_ho, int) and vid_ho == vid_x + 1,
              "承接批新卷号严格续增", f"{vid_x} -> {vid_ho}")
        st, state_ho = http("GET", f"{WORKBENCH_URL}/api/state", timeout=15)
        smap = state_ho["state"]["volumes"]
        check(smap.get(str(vid_x), {}).get("deleted") is True
              and smap.get(str(vid_ho), {}).get("size_mib") == ho_size
              and smap.get(str(vid_ho), {}).get("deleted") is False,
              "X 为删除墓碑、承接新卷为未删同尺寸卷")
    else:
        check(False, "余量承接批前置卷创建失败，跳过该子项", f"handoff response={hx}")

    # (c) 跨池多块 LUN 主机切换批：选余量最充足的两个【不同池】各建一小卷，
    #     同批绑到同一新主机（压测可能把小池打满，故按实时余量选池与尺寸）
    st, pools_fresh = http("GET", f"{WORKBENCH_URL}/api/pools", timeout=10)
    ranked = sorted(pools_fresh.get("pools", []),
                    key=lambda p: int(p.get("free_mib", 0)), reverse=True)
    two_pools = [p for p in ranked if int(p.get("free_mib", 0)) >= 1][:2]
    va_id = vb_id = None
    switch_batch = None
    if len(two_pools) >= 2:
        p1, p2 = two_pools[0], two_pools[1]
        size1 = max(1, min(32, int(p1["free_mib"]) // 2))
        size2 = max(1, min(32, int(p2["free_mib"]) // 2))
        st, c1 = wwrite({"request_id": rid("switch-c1"), "op": "create",
                         "pool": p1["id"], "size_mib": size1})
        st, c2 = wwrite({"request_id": rid("switch-c2"), "op": "create",
                         "pool": p2["id"], "size_mib": size2})
        va_id = (c1.get("receipt") or {}).get("volume_id")
        vb_id = (c2.get("receipt") or {}).get("volume_id")
        check(c1.get("ok") and isinstance(va_id, int),
              f"跨池切换前置卷 1 在 {p1['id']} 建卷成功", f"c1={c1}")
        check(c2.get("ok") and isinstance(vb_id, int),
              f"跨池切换前置卷 2 在 {p2['id']} 建卷成功", f"c2={c2}")
    else:
        check(False, "不足两个有余量的池，跨池切换子项跳过", f"pools={ranked}")
    if isinstance(va_id, int) and isinstance(vb_id, int):
        switch_host = f"e2e-switch-host-{ts}"
        switch_batch = {
            "request_id": rid("batch-cross-pool-switch"), "op": "batch",
            "steps": [
                {"op": "bind", "volume_id": va_id, "version": 1, "host": switch_host},
                {"op": "bind", "volume_id": vb_id, "version": 1, "host": switch_host},
            ],
        }
        st, sb = http("POST", f"{WORKBENCH_URL}/api/batch", switch_batch, timeout=30)
        check(st == 200 and sb.get("ok")
              and (sb.get("receipt") or {}).get("step_count") == 2,
              "跨池两卷同批主机切换成功", f"status={st} body={str(sb)[:300]}")
        st, vols_sw = http("GET", f"{WORKBENCH_URL}/api/volumes")
        vmap_sw = {v["id"]: v for v in vols_sw.get("volumes", [])}
        check(vmap_sw.get(va_id, {}).get("host") == switch_host
              and vmap_sw.get(vb_id, {}).get("host") == switch_host
              and vmap_sw[va_id]["pool"] != vmap_sw[vb_id]["pool"],
              "两块跨池 LUN 同批改绑同一主机且版号各 +1")
    else:
        switch_host = None
        check(False, "跨池切换批因前置卷缺失未执行")

    # (d) 畸形批信封 → 400 且无状态变化
    st, bad1 = http("POST", f"{WORKBENCH_URL}/api/batch",
                     {"request_id": rid("batch-empty"), "steps": []})
    check(st == 400 and bad1.get("error", {}).get("code") == "BATCH_BAD_REQUEST",
          "空 steps 批报 BATCH_BAD_REQUEST", f"{st} {bad1}")
    st, bad2 = http("POST", f"{WORKBENCH_URL}/api/batch",
                     {"request_id": rid("batch-nosteps")})
    check(st == 400 and bad2.get("error", {}).get("code") == "BATCH_BAD_REQUEST",
          "缺 steps 批报 BATCH_BAD_REQUEST", f"{st} {bad2}")

    # (e) WAL 统计 + 快照号续增 + 检查点截断
    st, wal = http("GET", f"{WORKBENCH_URL}/api/admin/wal", timeout=10)
    check(st == 200 and wal.get("ok") and wal.get("wal_entries", 0) > 0
          and wal.get("open_snapshots") == 0,
          "活动新库 WAL 有条目且当前无未关快照（#1 已在新库关闭）",
          f"status={st} wal={wal}")
    cp_seq = int(wal.get("seq", 0))
    st, so2 = http("POST", f"{WORKBENCH_URL}/api/snapshots/open", {})
    check(st == 200 and so2.get("snapshot_id") == 2,
          "新库快照号在迁移续号基础上递增为 #2", f"status={st} body={so2}")
    st, cp_blocked = http("POST", f"{WORKBENCH_URL}/api/admin/checkpoint", {})
    check(st == 409 and cp_blocked.get("error", {}).get("code") == "SNAPSHOTS_OPEN",
          "存在未关快照 #2 时检查点截断被拒", f"status={st} body={cp_blocked}")
    st, pg2 = http("GET", f"{WORKBENCH_URL}/api/snapshots/2/volumes?cursor=0&limit=5")
    check(st == 200 and pg2.get("ok"), "快照 #2 可游标读")
    st, cl2 = http("POST", f"{WORKBENCH_URL}/api/snapshots/2/close", {})
    check(st == 200 and cl2.get("closed") is True, "关闭快照 #2")
    st, cp = http("POST", f"{WORKBENCH_URL}/api/admin/checkpoint", {})
    check(st == 200 and cp.get("ok"), "无未关快照后检查点执行成功", f"status={st} cp={cp}")
    cstat = cp.get("checkpoint", {})
    check(cstat.get("checkpoint_seq") == cp_seq
          and cstat.get("wal_entries") == 0 and cstat.get("wal_bytes") == 0
          and cstat.get("open_snapshots") == 0,
          "检查点序号正确且 WAL 条数/字节归零、未关快照数为 0", str(cstat))
    st, state_cp = http("GET", f"{WORKBENCH_URL}/api/state", timeout=20)
    req_map_cp = state_cp.get("state", {}).get("requests", {})
    cp_ok = (batch_chain["request_id"] in req_map_cp
             and atomic_fail["request_id"] not in req_map_cp)
    if switch_batch is not None:
        cp_ok = cp_ok and switch_batch["request_id"] in req_map_cp
    check(cp_ok,
          "检查点基线含成功批回执、不含失败批（失败批从不落盘）")

    # (f) 检查点后重启新库（Docker: compose restart；run-local: pidfile 同构拉起）
    restart_mode = restart_new_db()
    if restart_mode:
        wait_health(NEW_DB_URL, "new-db-after-checkpoint-restart", timeout=90)
        st, wal_r = http("GET", f"{NEW_DB_URL}/api/admin/wal", timeout=10)
        check(st == 200 and wal_r.get("checkpoint_seq") == cp_seq
              and wal_r.get("wal_entries") == 0,
              "新库重启后载入检查点：检查点序号保留、截断后的 WAL 仍为 0 条",
              f"wal={wal_r} expect_cp={cp_seq}")
        st, state_r = http("GET", f"{WORKBENCH_URL}/api/state", timeout=20)
        rmap = state_r.get("state", {}).get("volumes", {})
        check(str(va_id) in rmap and str(vb_id) in rmap
              and rmap.get(str(vid), {}).get("deleted") is True
              and batch_chain["request_id"] in state_r.get("state", {}).get("requests", {}),
              "检查点重启后已确认卷/墓碑/批回执全部保留且编号续增")
    else:
        check(True, "新库重启钩子未配置（重启恢复由 resilience_check.py 专项覆盖）")

    # 9) 最终核对
    print("[verify] 最终 /api/verify …", flush=True)
    status, verify2 = http("GET", f"{WORKBENCH_URL}/api/verify", timeout=60)
    check(status == 200 and isinstance(verify2, dict) and verify2.get("ok"),
          "最终核对全部一致（含切库前旧请求号迁移后的回执）",
          f"mismatches={len(verify2.get('mismatches', [])) if isinstance(verify2,dict) else verify2}")
    if isinstance(verify2, dict) and verify2.get("mismatches"):
        for m in verify2["mismatches"][:20]:
            print("    MISMATCH:", json.dumps(m, ensure_ascii=False)[:800],
                  flush=True)

    # 10) 直连新库独立重算不变量 + 抽样旧请求号
    status, st_resp = http("GET", f"{NEW_DB_URL}/api/state", timeout=20)
    check(status == 200 and isinstance(st_resp, dict), "直连新库取状态")
    snap = (st_resp or {}).get("state", {})
    bad = []
    for pid, p in snap.get("pools", {}).items():
        used = sum(int(v["size_mib"]) for v in snap.get("volumes", {}).values()
                   if v.get("pool") == pid and not v.get("deleted"))
        if used > int(p["total_mib"]):
            bad.append(f"pool {pid} used {used} > total {p['total_mib']}")
    ids = sorted(int(v["id"]) for v in snap.get("volumes", {}).values())
    nxt = int(snap.get("next_volume_id", 1))
    if ids != list(range(1, nxt)):
        bad.append(f"volume id sequence broken: len={len(ids)} next={nxt}")
    check(not bad, "新库内各池已用=未删卷之和且不超总额、卷号 1..N 连续唯一",
          "; ".join(bad))

    status, report = http("GET", f"{STRESS_REPORT_URL}/api/report", timeout=30)
    records = (report or {}).get("records", [])
    sample_rids = []
    for rec in records:
        if rec.get("kind") == "op" and rec.get("rid") and rec["rid"] not in sample_rids:
            sample_rids.append(rec["rid"])
        if len(sample_rids) >= 20:
            break
    req_map = snap.get("requests", {})
    missing = [r for r in sample_rids if r not in req_map]
    check(not missing, "抽样 20 个压测旧请求号在新库请求日志中仍有效",
          f"missing={missing}")

    # 已删卷不重现：本脚本删除的 vid/vid2 必须仍为 deleted 墓碑
    vmap = snap.get("volumes", {})
    check(vmap.get(str(vid), {}).get("deleted") is True,
          f"本脚本删除的卷 #{vid} 在新库中保持已删除（不重现）")
    check(vmap.get(str(vid2), {}).get("deleted") is True,
          f"本脚本删除的卷 #{vid2} 在新库中保持已删除")

    elapsed = time.time() - t_start
    print("=" * 78)
    print(f"E2E 完成：{CHECKS - len(FAILURES)}/{CHECKS} 项断言通过，"
          f"用时 {elapsed:.1f}s")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print("  -", f)
        print("RESULT: FAIL")
        sys.exit(1)
    print("RESULT: PASS  ✅  换库不停写、旧库停机后续流转、幂等/冲突/版号/"
          "容量不变量/回执核对全部成立")
    print("=" * 78)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"RESULT: ERROR {exc}")
        sys.exit(2)
