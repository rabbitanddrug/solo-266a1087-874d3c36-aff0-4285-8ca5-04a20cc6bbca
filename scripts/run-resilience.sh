#!/usr/bin/env bash
# 新特性韧性验收：自包含拉起 旧库/新库/工作台 三个本地进程，
# 跑 scripts/resilience_check.py（批事务/读快照/检查点/半写恢复/检查点换库）。
# 不依赖 Docker 与压测端；端口可用 RESIL_WB_PORT/RESIL_OLD_PORT/RESIL_NEW_PORT 覆盖。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
exec python3 -u "$ROOT/scripts/resilience_check.py" "$@"
