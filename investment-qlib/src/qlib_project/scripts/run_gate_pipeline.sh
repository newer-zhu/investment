#!/bin/zsh
# 闸门优先的每日流水线: 先判大盘, 再决定要不要拉全量数据。
#
# 为什么要这么设计:
#   完整数据更新 = dolt pull(约 1 分钟) + 转 qlib bin(约 9 分钟)。
#   先只 pull + 查指数判闸门, 至少能在开盘前就知道今天能不能买, 不用等 10 分钟。
#
# ⚠️ 但**闸门关 ≠ 跳过流水线**(2026-12-09 修正):
#   最初这里写的是"关了就直接收工, 反正也不买", 那是个错的设计 ——
#   ① 熔断只读信号库, 不训练不写库 → 指标冻在旧值 → "恢复后自动解除"永不发生;
#      而熔断与闸门重叠率 90.9%, 关闸期正是熔断触发期, 冻结必然撞上。
#   ② 关闸期那封邮件是唯一信息出口(持仓怎么处理/熔断到哪步/大盘位置)。
#   现在: 闸门关照样跑完整流程, 由 predict_day 内部的闸门分支负责"不出推荐、
#   不写 csv, 但训练+写库+发状态邮件"。省下的只是心里那点时间, 换来的是信息盲区。
#
# 幂等: 同一天只跑一次 (logs/.gate_pipeline_done 记日期)。
#       launchd(22:00) 与 WorkBuddy 定时任务(22:30) 谁先触发都行,
#       后来者读到 done 标记就直接输出当天摘要退出, 不会重复拉数据/发邮件。
#       --force 可强制重跑。
#
# 用法: bash run_gate_pipeline.sh [--force]
set -o pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
LOG_DIR="$PROJECT_ROOT/logs"
PYTHON="/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python"
TODAY="$(date +%Y-%m-%d)"
DONE_FLAG="$LOG_DIR/.gate_pipeline_done"
LOCK_DIR="$LOG_DIR/.gate_pipeline.lock"
SUMMARY_FILE="$LOG_DIR/.last_gate_summary.txt"
LOG="$LOG_DIR/daily_gate_$(date +%Y%m%d).log"

# launchd 给的是精简 PATH (/usr/bin:/bin:/usr/sbin:/sbin), 里面没有 /usr/local/bin,
# 而 docker 在 /usr/local/bin/docker → gate_precheck 的 subprocess 会抛 FileNotFoundError
# 并报"docker 命令不存在"(rc=127)。此处显式补齐, 与 run_daily_pipeline.sh 保持一致。
export PATH="/Users/zhuhongduo/miniconda3/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$PATH"

export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"
mkdir -p "$LOG_DIR"

FORCE=0
[ "${1:-}" = "--force" ] && FORCE=1

log() { echo "[$(date '+%F %T')] $*" | tee -a "$LOG"; }

# 摘要: 闸门判定 + 最新一份推荐 csv (定时任务直接读这段)
print_summary() {
  echo "=== GATE_SUMMARY ==="
  echo "日期: $TODAY"
  if [ -f "$SUMMARY_FILE" ]; then
    cat "$SUMMARY_FILE"
  else
    echo "闸门: (无记录)"
  fi
  local csv
  csv="$(ls -t "$PROJECT_ROOT/data/trend_predictions/"trend_picks_*.csv 2>/dev/null | head -1)"
  if [ -n "$csv" ]; then
    echo "--- 最新推荐: $(basename "$csv")"
    cat "$csv"
  else
    echo "--- 无推荐 csv"
  fi
}

# ---- 0) 当天已跑过就只输出摘要 (幂等) ----
if [ "$FORCE" != "1" ] && [ -f "$DONE_FLAG" ] && [ "$(cat "$DONE_FLAG")" = "$TODAY" ]; then
  log "今日($TODAY)已执行过, 不重复拉数据"
  print_summary
  exit 0
fi

# ---- 互斥: 防止 launchd 与 WorkBuddy 定时任务同时进来 ----
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  echo "已有实例在跑, 本次退出"
  log "已有实例在跑, 本次退出"
  exit 0
fi
trap 'rmdir "$LOCK_DIR" 2>/dev/null' EXIT INT TERM

# ---- 1) 非交易日直接收工 ----
verdict="$("$PYTHON" -m qlib_project.scripts.is_trading_day 2>&1)"
echo "$verdict" >> "$LOG"
if printf '%s\n' "$verdict" | grep -q "NOT_TRADING_DAY"; then
  log "非交易日, 不拉数据不预测"
  exit 0
fi

# ---- 2) 闸门预检 (只 pull + 查指数, 约 1 分钟) ----
log "闸门预检开始 (dolt pull + 指数查询)"
gate_out="$("$PYTHON" -m qlib_project.scripts.gate_precheck 2>&1)"
gate_rc=$?
printf '%s\n' "$gate_out" | tee -a "$LOG"

# 落盘摘要 (只留判定结论 + 关键数值, 供定时任务直接读)
_verdict="$(printf '%s\n' "$gate_out" | grep -aE "^GATE_" | tail -1)"
_detail="$(printf '%s\n' "$gate_out" | grep -aE "偏离|开闸线" | tail -2)"
printf '闸门: %s\n%s\n' "${_verdict:-GATE_UNKNOWN}" "$_detail" > "$SUMMARY_FILE"

case "$gate_rc" in
  0)  log "✅ 闸门开 → 继续拉全量数据并预测" ;;
  10) # 闸门关 ≠ 什么都不做, 也不能整周静默:
      # ① 熔断只读信号库, 库一冻指标就冻在旧值, "恢复后自动解除"永远不可能发生;
      #    而熔断与闸门重叠率 90.9% —— 关闸期正是熔断触发期, 冻结必然撞上。
      # ② 关闸期每天那封邮件是唯一的信息出口(持仓怎么处理/熔断到哪一步/大盘位置),
      #    不买不等于没有需要决策的事。
      # 代价: 每天多约 9 分钟 bin 转换。12-02 之前本来就是每天跑, 磁盘/耗时已验证可承受。
      log "⛔ 闸门关 → 仍跑完整流水线(训练+写库+状态邮件, 不出推荐、不写 csv)" ;;
  *)  log "⚠️ 闸门无法判定(rc=$gate_rc) → 保守起见照常拉数据并预测" ;;
esac

# ---- 3) 完整流水线 (数据更新 → 周一刷新基础池 → predict → 周一补信号) ----
log "调用完整流水线"
FORCE=1 /bin/zsh "$SCRIPT_DIR/run_daily_pipeline.sh"

# ---- 3.5) 净值账本 (只用持仓 + 收盘价, 不依赖 predict 的成败; 失败不阻断主流程) ----
"$PYTHON" -m qlib_project.scripts.update_nav >> "$LOG" 2>&1 \
  || log "⚠️ 净值账本更新失败 (不影响主流程); 手动补: python -m qlib_project.scripts.update_nav"

# ---- 4) 校验数据是否真的推进到当天, 没推进就不打 done 标记(留给稍后的重试) ----
cal_last="$(tail -1 "$PROJECT_ROOT/data/source/qlib_bin/calendars/day.txt" 2>/dev/null)"
if [ "$cal_last" != "$TODAY" ]; then
  log "⚠️ 行情日历末行=$cal_last, 未推进到 $TODAY → 本次不记为完成, 可重跑"
  print_summary
  exit 3
fi

echo "$TODAY" > "$DONE_FLAG"
log "完成"

# ---- 5) 健康自检: 只写日志, 非 ok 才额外发一封邮件(不改变本脚本退出码) ----
"$PYTHON" -m qlib_project.scripts.health_check --email >> "$LOG" 2>&1 || true

print_summary
