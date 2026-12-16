from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]   # investment-qlib/
REPO_ROOT = PROJECT_ROOT.parent                       # investment/ (repo root)

# ================== 配置文件 ==================
CONFIG_PATH = REPO_ROOT / "config.ini"

# ================== 数据根路径 ==================
# 量价数据路径 (注意: 这是 qlib bin 格式的导出目录, 不是 dolt 原始库)
DATA_PATH = PROJECT_ROOT / "data" / "source" / "qlib_bin"

# ================== 股票池文件 ==================
# 基础池: 仅主板+行业过滤（不含动态量价过滤），用于滚动训练的每周刷新
BASE_POOL = DATA_PATH / "instruments" / "my_base_pool.txt"
TREND_POOL = DATA_PATH / "instruments" / "my_trend_pool.txt"

# ================== ST 日历（点阵风险警示名单，不进 dolt） ==================
# 历史逐日快照（2016-08-09 起，原 dolt feature/is_st 分支 + 容器 st_info 合并）
ST_DATA_DIR = PROJECT_ROOT / "data" / "source" / "st_info"
ST_SNAPSHOT_RAW = ST_DATA_DIR / "st_daily_snapshots.parquet"
# tushare namechange 原始事件表（增量）
ST_NAMECHANGE_RAW = ST_DATA_DIR / "st_namechange.parquet"
# 区间表：ts_code, symbol, name, start_date, end_date, source（build_base_pool 查它）
ST_CALENDAR = ST_DATA_DIR / "st_calendar.parquet"
ST_UPDATE_STATE = ST_DATA_DIR / "update_state.json"

# ================== 模型存储 ==================
MODELS_DIR = PROJECT_ROOT / "data" / "models"
TREND_MODEL_DIR = MODELS_DIR / "trend"

# 趋势策略: 滚动重训的模型不落这份固定文件, 只有信号文件是长期复用/增量的
TREND_SIGNAL_FILE = TREND_MODEL_DIR / "lgb_trend_pred.pkl"

# ================== 预测结果输出 ==================
TREND_PREDICTIONS_DIR = PROJECT_ROOT / "data" / "trend_predictions"
# 回测绩效摘要 (backtest_trend.py 生成, 存档用)
TREND_BACKTEST_SUMMARY = PROJECT_ROOT / "logs" / "trend_backtest_summary.json"

# ================== 趋势交易规则 (回测与仓位管理共用, 修改需保持一致) ==================
TREND_RULES = {
    "topk": 3,
    "max_positions": 3,
    "hold_days": 5,
    "stop_loss": -0.08,
    "take_profit": 0.10,
    "trend_exit": True,
    "trend_exit_ma": 10,
    "trend_exit_buffer": 0.01,
    "trend_break_min_hold": 2,
    # --- 大盘 MA20 风控 (回测 backtest_trend 与实盘 predict_day 共用, 必须一致) ---
    # use_market_filter=True: 大盘收盘 < MA20 时"暂停买入"(已有持仓按各自规则继续持有)
    # market_exit=True:       大盘收盘 < MA20 时"全仓离场"(更激进, 与上者可叠加)
    "use_market_filter": True,
    "market_exit": False,
    # 闸门滞回带 (防 whipsaw): 收盘跌破 MA20*(1-buffer) 才关, 站上 MA20*(1+buffer) 才开,
    # 中间地带维持原状态; confirm = 需要连续多少天确认才真正翻态。
    # buffer=0 且 confirm=1 → 等价于原逻辑 (close>=MA20), 便于回测对照。
    #
    # 为什么取 1%: 2026 全年实测(见 readme "闸门滞回带") buffer 0/1%/2% 的翻态次数 27/13/7,
    # 收益单调走好, 但 2% 的增量几乎全部来自 6-8 月一段, 且进出场各滞后 3/2 天
    # (V 型反转时会踏空第一波); 1% 的增益分散在 1/3/4/5/8 月, 代价仅 进场滞后 1.2 天、
    # 离场滞后 0.2 天 —— 用最小的滞后换掉一半的 whipsaw, 是"稳"与"敏"的折中点。
    # confirm=2 在 buffer=0 时反而更差(-16% vs -10.6%), 收益不稳定, 故保持 1。
    "market_gate_buffer": 0.01,
    "market_gate_confirm": 1,
    # 分层限仓(实验性, 默认 None = 保持二元开关): "偏离度阈值:目标仓位数" 逗号列表。
    # 例 "0.02:3,0.00:2" → 高于 MA20 2% 满仓 3 只; 0~2% 最多 2 只; 跌破下轨 0 只。
    # 目的: 缓解"开闸即满仓 3 只 → 单批建仓质量决定整月"。仅限制开仓上限, 不强制减仓。
    "market_gate_slots": None,
    # 止损/趋势破坏卖出后, 多少自然日内禁止重买同一只票 (防 whipsaw, 回测与实盘共用)
    "stop_cooldown_days": 3,
    "signal_max_age": 10,
    "min_price": 1.0,
    "vol_ratio_max": 1.5,
    # 买入端 bias_20d 上界(相对 MA20 的偏离): 超过即不进候选, None = 关闭(旧行为)。
    # 定位是"尾部护栏", 不是为了多赚: 2026 全年 4876 条候选实测, >30% 那档期望 5 日收益
    # 明显偏低(30-40%: -1.66%, 40-60%: -2.83%, 全样本 -0.20%), 但在真实买入点(每日 score
    # 前 3)只拦掉 4.2% 的票, 被拦与保留组均值差 -0.45%、p=0.88, 统计上不可区分。
    # 所以: 留着能少追最贵的票, 别指望它提升收益; 收紧到 0.15~0.20 会砍掉 16%+ 候选,
    # 组合回测反而明显变差(-14.4% → -23.6%), 更低的阈值没有证据支持。
    # 只影响买入候选, 不影响训练池/持仓卖出。详见 readme "买入端 bias_20d 上界"。
    "buy_max_bias_20d": 0.30,
    # 买入端"近5日累计涨幅"上界: 超过即不进候选, None = 关闭(默认, 保持既有行为)。
    # 动机: 2026-12-04 选出的 SZ002774 次日因并购公告跌停, 事后怀疑"涨停/急涨后接力"是漏洞。
    # 实测(2026 全年 6411 条 score 前30 候选, 5 日前瞻收益)并不支持加硬门槛:
    #   近5日有涨停 n=1510 fwd5 +2.31% 胜率 53.5% | 无涨停 n=4447 +3.17% 胜率 58.0%
    #   近5日累计涨幅 15~20% n=328 +2.08% 胜率 53.4% | 20~25% n=126 +0.83% 胜率 42.9%
    # 即"越涨越弱"存在但单调性有限, 且**没有任何一组是负期望**; 拦掉它们等于砍正期望交易。
    # 与 buy_max_bias_20d 的历史实验同结论(收紧尾部护栏 → 组合回测反而变差)。
    # 故默认关闭, 仅保留为可复现的实验开关(CLI --max-cum5)。完整数据见 readme 同名章节。
    "buy_max_cum5": None,
    # --- 买入门开关 (2026-12-16 重设: 六道门实证消融后只留两道) ---
    # 六道门 = price(close_price>min_price) / vol_ratio(vol_ratio<vol_ratio_max) /
    #   limit_up(剔除当日涨停) / bias_20d(bias_20d<=buy_max_bias_20d) /
    #   bias_5d(bias_5d>候选70分位且>0.02) / ret_up(决策日收涨)。
    # 三个窗口的组合回测(同一信号库, 详见 readme "过滤门重设 (2026-12-16)"):
    #   六道全开(旧默认)     2025 +234% / 2026 +55% / 2026H2 -6.9%
    #   只留涨停+bias20(当前) 2025 +745% / 2026 +115% / 2026H2 +1.2%  (三窗口均最优)
    # 保留: limit_up 是执行必需(当日涨停买不进); bias_20d 是尾部护栏(单独去掉 2026H2 大幅变差)。
    # 关掉: bias_5d 分位门要求"近5日涨得最猛", 与模型学到的形态冲突(全样本 47.2% 的原始 top3
    #   被它踢掉, 是换票第一杀手; 原始 top1 只有 13% 能存活过门); ret_up 同属短期强势要求;
    #   vol_ratio 上界在组合回测无益; price 门拿**复权价**与 1 元比(误杀除权股), 并非真实价格门槛。
    "buy_gates": {
        "price": False,
        "vol_ratio": False,
        "limit_up": True,
        "bias_20d": True,
        "bias_5d": False,
        "ret_up": False,
    },
    # --- 模型失效熔断 (model_breaker) ---
    # 指标: "过门后实际会买的 top-k 股票"的 6 日前瞻收益, 滚动 20 个交易日的均值。
    #   < 0 表示"最近 20 天按策略买是亏的", 连续 model_breaker_days 天为负则触发。
    # 为什么不用 RankIC: 2026-08 滚动 RankIC +0.166, 同期 6 笔交易均值 -5.6%(含 -22%),
    #   IC 与实盘盈亏背离 —— 策略只买最顶部 3 只, 中段排序好坏不影响它。
    # 为什么用"过门后"而非模型原始 top3: 过滤门会把 top3 换成 rank 4-8 的次优票
    #   (全样本 top1-3 +8.34% vs top4-10 +0.49%), 原始 top3 指标 7-8 月全为正,
    #   只有过门后的指标在 7 月下旬就转负。完整三指标对照见 model_breaker.py 文件头。
    #
    # mode: "off"(不计算) / "warn"(只在日志与邮件提示, 不拦单) / "block"(触发即暂停新买入)
    # **当前 block**(2026-12-07 起): 触发即暂停新买入, 已有持仓仍按各自风控规则管理。
    #   依据: 熔断指标 -3.18%、连续 15 个交易日在亏损区; 且 RankIC 9-11 月已衰减到
    #   0.017(t=0.65, 统计上与 0 无法区分), 此时继续开新仓是负期望(alpha≈0, 只剩 beta+成本)。
    #   ⚠ 诚实声明: 该规则在 2026 全年 60 笔交易上"拦不到任何交易"(负值区与开仓时点错开),
    #   回测无法证明它能改善收益。切 block 用的是"当下期望值"判断, 不是"历史已验证据"。
    #   恢复条件: 指标回到 0 以上, 熔断自动解除(无需手动改回)。要退回只告警改成 "warn"。
    "model_breaker_mode": "block",
    "model_breaker_roll": 20,          # 滚动窗口(交易日)
    "model_breaker_lag": 6,            # 收益确认滞后(交易日): t+6 收盘价才可知
    "model_breaker_days": 5,           # 连续多少个交易日为负才触发
    "model_breaker_threshold": 0.0,    # 指标阈值: 低于此值算"亏损区"(0 = 不赚钱就停)
    # --- 回测评估窗口 ---
    # 起点固定在"能覆盖一次完整闸门开→关周期"的位置(约 105 个交易日, 回测本身 ~1 分钟);
    # 终点默认跟随信号文件最后一天 + signal_max_age, 让最后一批仓位按规则走完。
    # 详见 readme "回测区间怎么选"。
    "backtest_start": "2026-06-01",
}

# ================== 持仓状态 (position_manager 记录实盘持仓) ==================
TREND_POSITIONS_FILE = PROJECT_ROOT / "data" / "positions" / "trend_positions.json"
# 实盘净值账本: 每日一行 (现金 + 持仓市值), 由成交流水反推, 见 strategy/nav_ledger.py
TREND_NAV_FILE = PROJECT_ROOT / "data" / "positions" / "nav.csv"

# ================== 行情数据新鲜度探测 ==================
# 用几只高流动性标的判断"某交易日行情是否已入库"; 实盘预测与流水线共用同一组, 避免两边判断不一致。
PROBE_CODES = ["SH600000", "SZ000001", "SH601318", "SZ000858", "SH600036"]

# 注: 原 TUSHARE_TOKEN 常量已移除 —— 需要时用 utils.secrets.get_secret("TUSHARE_TOKEN")。
# ST 日历的增量更新(scripts/update_st_calendar.py) 走 tushare namechange 官方接口, 直连 api.tushare.pro。

TECH_KEYWORDS = [
    # 1. 硬科技（半导体、先进制造与材料）
    "半导体", "芯片", "集成电路", "电子", "元器件",
    "光电", "光学", "材料", "传感器", "光刻机", "光刻胶", 
    "先进封装", "Chiplet", "HBM", "半导体设备", "先进制造",
    "工业母机", "增材制造", "3D打印", "数控系统", "靶材",

    # 2. 软件 / AI / 数字经济 / 信创
    "软件", "计算机", "信息", "信息化", "系统",
    "人工智能", "AI", "大模型", "算法", "IT", 
    "云", "云计算", "SaaS", "数据", "数据要素",
    "数字", "数字经济", "信创", "网络安全", "边缘计算",

    # 3. 通信 / 算力基础设施
    "通信", "5G", "6G", "卫星", "互联网", "航天",
    "物联网", "IDC", "算力", "服务器", "CPO", "光模块", 
    "液冷", "光通信", "散热", "空管",

    # 4. 新能源科技
    "新能源", "储能", "锂电", "电池",
    "光伏", "风电", "逆变器",
    "氢能", "充电桩", "生物",

    # 5. 汽车科技
    "智能驾驶", "自动驾驶", "车联网",
    "激光雷达", "雷达",
    "汽车电子", "智能座舱",

    # 6. 前沿概念 / 新质生产力
    "机器人", "人形机器人", "低空", "无人机",
    "AR", "VR", "MR", "元宇宙", "区块链", "Web3",
    "量子", "量子计算", "脑机",  
    "碳纤维", "合成生物", "基因", "创新"
]
