#!/bin/zsh
# 数据更新: 在 Docker 容器 quirky_joliot 内跑 dump_qlib_bin.sh /
# 输出写进挂载的 investment-qlib/data/source (predict 读取的 qlib_bin)
# 注意: 由 run_daily_pipeline.sh 调用, 单独跑也可以。
export PATH="/Users/zhuhongduo/miniconda3/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$PATH"
CONTAINER="quirky_joliot"
LOG_DIR="/Users/zhuhongduo/Code/investment/investment-qlib/logs"
mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/daily_data_update_$(date +%Y%m%d).log"

echo "[$(date '+%F %T')] 数据更新开始 (容器 $CONTAINER)" >> "$LOG"

# ---- 跑前清理 (2026-09-07 修复) ----
# dump_qlib_bin.sh 用 `dolt sql-server &` 后台起服务且从不清理, 上次运行残留的 server
# 会占 3306 / /tmp/mysql.sock, 并让下次新起的 sql-server 读到旧库 → "table not found"
# (表现: 手动跑能成、定时 09:18 跑必失败)。这里先杀掉残留 dolt 进程 + 删陈旧 socket。
echo "[$(date '+%F %T')] 清理上次残留的 dolt sql-server / 陈旧 socket" >> "$LOG"
docker exec "$CONTAINER" bash -c 'pkill -f "dolt sql-server" 2>/dev/null; pkill -x dolt 2>/dev/null; sleep 2; rm -f /tmp/mysql.sock 2>/dev/null; true' >> "$LOG" 2>&1

# Docker Desktop 唤醒后可能未就绪: 重试最多 3 次, 每次间隔 30s
ok=0
for i in 1 2 3; do
  if docker exec "$CONTAINER" bash /investment_data/dump_qlib_bin.sh / >> "$LOG" 2>&1; then
    ok=1
    break
  fi
  echo "[$(date '+%F %T')] 第 ${i} 次失败, 30s 后重试" >> "$LOG"
  sleep 30
done
if [ "$ok" -eq 1 ]; then
  echo "[$(date '+%F %T')] 数据更新完成" >> "$LOG"
  exit 0
fi

# ---- 结果兜底校验 (2026-11-08) ----
# 故障现象: 11-06 连续 3 次报"数据更新失败", 但 qlib_bin 里 11-05/11-06 数据是完整的。
# 根因在容器脚本结尾: 生成 tarball 的 `tar -czvf` 已被注释, 却仍留着 `ls -lh ./qlib_bin.tar.gz`,
# 文件不存在 → 该行返回非0 → 整个 dump_qlib_bin.sh 退出码非0, pipeline 每晚白白跳过 predict。
# (容器内那行已修, 但容器重建会丢, 所以这里再加一道基于结果的判定。)
# 判定依据: dump 顺序中 calendars/day_future.txt 是最后一个数据写入项,
# 其后只剩 qlib_index catalog 拷贝 → "日历推进到今天" 等价于 "全量数据已落盘"。
# (原 dump 脚本结尾的 ST 名单块已于 2026-12-15 移除，ST 改由宿主机 namechange 日历维护。)
CAL="/Users/zhuhongduo/Code/investment/investment-qlib/data/source/qlib_bin/calendars/day.txt"
LAST_CAL=$(tail -1 "$CAL" 2>/dev/null | tr -d '[:space:]')
TODAY=$(date +%Y-%m-%d)
echo "[$(date '+%F %T')] 容器返回非0, 走结果校验: 日历末行=$LAST_CAL 今天=$TODAY" >> "$LOG"
if [ "$LAST_CAL" = "$TODAY" ]; then
  echo "[$(date '+%F %T')] ✅ 数据其实已完整落盘 (日历已推进到今天), 判定成功" >> "$LOG"
  exit 0
fi
echo "[$(date '+%F %T')] ❌ 数据更新失败 (已重试3次, 日历未推进), 返回非0让 pipeline 跳过本次 predict" >> "$LOG"
exit 1
