#!/bin/zsh
# 每日流水线 (由 launchd 定时触发, 见 ~/Library/LaunchAgents/com.investment.trendpipeline.plist):
#   1) 数据更新 (Docker 容器 dump_qlib_bin, 输出到 data/source/qlib_bin)
#   2) 趋势 predict (读更新后的数据 → 推荐/邮件/后端), 更新完成立即执行
# 整段用 caffeinate -i -s 保活, 防止 Mac 在两步之间或过程中睡眠。
# 注意: launchd 启动时 cwd=/ , 先 cd 到项目根, 避免相对路径日志报只读。
export PATH="/Users/zhuhongduo/miniconda3/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$PATH"
PROJECT_ROOT="/Users/zhuhongduo/Code/investment/investment-qlib"
cd "$PROJECT_ROOT" || exit 1
SCRIPTS="$PROJECT_ROOT/src/qlib_project/scripts"
LOG_DIR="$PROJECT_ROOT/logs"
PYTHON="/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python"
export PYTHONPATH="$PROJECT_ROOT/src:${PYTHONPATH:-}"
mkdir -p "$LOG_DIR"

echo "[$(date '+%F %T')] pipeline 启动 (数据更新 → predict)" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
if /usr/bin/caffeinate -i -s /bin/zsh "$SCRIPTS/run_daily_data_update.sh"; then
  echo "[$(date '+%F %T')] 数据更新成功, 开始 predict" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
  # 周一刷新基础池 (主板∩非ST∩未失效), 失败只告警不阻断, predict 会沿用旧文件
  if [ "$(date +%u)" = "1" ]; then
    echo "[$(date '+%F %T')] 周一: 刷新基础池 my_base_pool.txt" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
    "$PYTHON" -m qlib_project.select.build_base_pool >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log" 2>&1 \
      || echo "[$(date '+%F %T')] ⚠️ 基础池刷新失败, 沿用旧文件" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
  fi
  /usr/bin/caffeinate -i -s /bin/zsh "$SCRIPTS/run_daily_predict.sh"
else
  echo "[$(date '+%F %T')] ❌ 数据更新失败, 本次跳过 predict" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
fi
echo "[$(date '+%F %T')] pipeline 结束" >> "$LOG_DIR/daily_pipeline_$(date +%Y%m%d).log"
