from pathlib import Path

from qlib_project.utils.secrets import get_secret

PROJECT_ROOT = Path(__file__).resolve().parents[2]   # investment-qlib/
REPO_ROOT = PROJECT_ROOT.parent                       # investment/ (repo root)

# ================== 配置文件 ==================
CONFIG_PATH = REPO_ROOT / "config.ini"

# ================== 数据根路径 ==================
SOURCE_PATH = PROJECT_ROOT / "data"
# 量价数据路径
DATA_PATH = PROJECT_ROOT / "data" / "source" / "qlib_bin"
FINANCE_PATH = PROJECT_ROOT / "data" / "source" / "finance"

# ================== 股票池文件 ==================
FILTERED_POOL = DATA_PATH / "instruments" / "my_filtered_pool.txt"
TRASH_POOL = DATA_PATH / "instruments" / "my_trash_pool.txt"
# 基础池: 仅主板+行业过滤（不含动态量价过滤），用于滚动训练的每周刷新
BASE_POOL = DATA_PATH / "instruments" / "my_base_pool.txt"
TREND_POOL = DATA_PATH / "instruments" / "my_trend_pool.txt"

# ================== 模型存储 ==================
MODELS_DIR = PROJECT_ROOT / "data" / "models"
TREND_MODEL_DIR = MODELS_DIR / "trend"
REBOUND_MODEL_DIR = MODELS_DIR / "rebound"

# 趋势策略
TREND_MODEL_FILE = TREND_MODEL_DIR / "lgb_trend_model.pkl"
TREND_FEATURE_FILE = TREND_MODEL_DIR / "trend_refined_features.json"
TREND_SIGNAL_FILE = TREND_MODEL_DIR / "lgb_trend_pred.pkl"

# 反弹策略
REBOUND_MODEL_FILE = REBOUND_MODEL_DIR / "lgb_rebound_model.pkl"
REBOUND_FEATURE_FILE = REBOUND_MODEL_DIR / "rebound_refined_features.json"
REBOUND_SIGNAL_FILE = REBOUND_MODEL_DIR / "lgb_rebound_pred.pkl"

# ================== 预测结果输出 ==================
TREND_PREDICTIONS_DIR = PROJECT_ROOT / "data" / "trend_predictions"
REBOUND_PREDICTIONS_DIR = PROJECT_ROOT / "data" / "rebound_predictions"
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
    # --- 回测评估窗口 ---
    # 起点固定在"能覆盖一次完整闸门开→关周期"的位置(约 105 个交易日, 回测本身 ~1 分钟);
    # 终点默认跟随信号文件最后一天 + signal_max_age, 让最后一批仓位按规则走完。
    # 详见 readme "回测区间怎么选"。
    "backtest_start": "2026-06-01",
}

# ================== 持仓状态 (position_manager 记录实盘持仓) ==================
TREND_POSITIONS_FILE = PROJECT_ROOT / "data" / "positions" / "trend_positions.json"

# ================== 行情数据新鲜度探测 ==================
# 用几只高流动性标的判断"某交易日行情是否已入库"; 实盘预测与流水线共用同一组, 避免两边判断不一致。
PROBE_CODES = ["SH600000", "SZ000001", "SH601318", "SZ000858", "SH600036"]

# ================== API Token ==================
# 不再硬编码: 取 环境变量 TUSHARE_TOKEN / investment-qlib/.env / config.ini[secrets]
# 缺失时为空字符串, 由调用方 require_secret("TUSHARE_TOKEN") 报错。
TUSHARE_TOKEN = get_secret("TUSHARE_TOKEN")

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
