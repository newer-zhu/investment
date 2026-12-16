#!/bin/zsh
# 每日流水线 (由 launchd 定时触发, 每天 22:00, 见 ~/Library/LaunchAgents/com.investment.trendpipeline.plist):
#   0) 非交易日短路 (周末/法定节假日直接退出)
#   1) 数据更新 (Docker 容器 dump_qlib_bin, 输出到 data/source/qlib_bin)
#   2) 趋势 predict (读更新后的数据 → 推荐/邮件/后端), 更新完成立即执行
# 整段用 caffeinate -i -s 保活, 防止 Mac 在两步之间或过程中睡眠。
# 注意: launchd 启动时 cwd=/ , 先 cd 到项目根, 避免相对路径日志报只读。
# 手动强制跑 (含周末/节假日): FORCE=1 /bin/zsh run_daily_pipeline.sh
export PATH="/Users/zhuhongduo/miniconda3/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$PATH"
PROJECT_ROOT="/Users/zhuhongduo/Code/investment/investment-qlib"
cd "$PROJECT_ROOT" || exit 1
SCRIPTS="$PROJECT_ROOT/src/qlib_project/scripts"
LOG_DIR="$PROJECT_ROOT/logs"
LOG="$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
PYTHON="/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python"
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"
mkdir -p "$LOG_DIR"

# ---- 0) 非交易日短路 ----
# 周末/节假日没有新数据, 跑了也只是白起一次 Docker + dump。
# 裁决由 python 模块给 (最后一行 TRADING_DAY / NOT_TRADING_DAY):
# 优先看 qlib 日历是否已覆盖今天, 未覆盖则用法定节假日兜底。
# 读不到裁决 (=模块自己崩了) 时照常跑 —— 宁可空跑一次, 不能漏掉交易日。
if [ "${FORCE:-0}" != "1" ]; then
  verdict=$("$PYTHON" -m qlib_project.scripts.is_trading_day 2>&1)
  echo "$verdict" >> "$LOG"
  if printf '%s\n' "$verdict" | grep -q "NOT_TRADING_DAY"; then
    echo "[$(date '+%F %T')] 非交易日, 跳过本次流水线 (强制执行: FORCE=1)" >> "$LOG"
    exit 0
  fi
fi

echo "[$(date '+%F %T')] pipeline 启动 (数据更新 → predict)" >> "$LOG"
if /usr/bin/caffeinate -i -s /bin/zsh "$SCRIPTS/run_daily_data_update.sh"; then
  echo "[$(date '+%F %T')] 数据更新成功, 开始 predict" >> "$LOG"
  # 周一刷新基础池 (主板∩非ST∩未失效), 失败只告警不阻断, predict 会沿用旧文件
  if [ "$(date +%u)" = "1" ]; then
    echo "[$(date '+%F %T')] 周一: 更新 ST 日历 (新浪当日快照 + 重建)" >> "$LOG"
    "$PYTHON" -m qlib_project.scripts.update_st_calendar >> "$LOG" 2>&1 \
      || echo "[$(date '+%F %T')] ⚠️ ST 日历更新失败, 沿用旧日历" >> "$LOG"
    echo "[$(date '+%F %T')] 周一: 刷新基础池 my_base_pool.txt" >> "$LOG"
    "$PYTHON" -m qlib_project.select.build_base_pool >> "$LOG" 2>&1 \
      || echo "[$(date '+%F %T')] ⚠️ 基础池刷新失败, 沿用旧文件" >> "$LOG"
  fi
  /usr/bin/caffeinate -i -s /bin/zsh "$SCRIPTS/run_daily_predict.sh"
  # 周一增量补信号 (放在 predict 之后, 不拖慢当天的邮件):
  # 只影响"回测能跑到哪天", 不影响实盘 predict; 失败只告警, 信号文件保持原样。
  # 全量 roll 要 2-3 小时, 增量只训练最近两周, 约 5-9 分钟。
  if [ "$(date +%u)" = "1" ]; then
    echo "[$(date '+%F %T')] 周一: 增量补信号 (最近 14 天, --append)" >> "$LOG"
    "$PYTHON" -m qlib_project.strategy.trend_strategy --mode roll --append \
      --test_start "$(date -v-14d +%Y-%m-%d)" --test_end "$(date +%Y-%m-%d)" >> "$LOG" 2>&1 \
      || echo "[$(date '+%F %T')] ⚠️ 增量补信号失败, 回测信号沿用旧文件" >> "$LOG"
  fi
else
  echo "[$(date '+%F %T')] ❌ 数据更新失败, 本次跳过 predict" >> "$LOG"
fi
echo "[$(date '+%F %T')] pipeline 结束" >> "$LOG"
