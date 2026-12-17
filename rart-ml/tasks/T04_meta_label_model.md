# T04 — 元标签模型

- 负责人：模型工程师
- 依赖：T02（特征/标签）、T03（候选事件表）
- 负责目录：`rart-ml/src/rart_ml/model/`、`tests/test_model_*.py`
- 产物目录：`rart-ml/artifacts/model/`
- 必读：`docs/strategy_design.md` §3-L3、`docs/acceptance.md` §2、`CONTRACTS.md` §3.4/§6

## 目标

在 L2 候选事件上训练/校准 **成功概率 p** 模型，输出 dev/valid 的 OOS 预测、模型卡、校准与特征重要性；与 scorecard 基准和随机基线比较。**holdout 锁定，不得读取。**

## 交付物

1. `model/scorecard.py`：等权经济符号打分卡（基准）。
2. `model/meta_label.py`：逻辑回归（L2/单调符号）与浅层 LightGBM（depth 2–3、leaves 4–8、min_data 200、L2=10、lr 0.02、early stop 50、max 300、feature_fraction 0.7、bagging 0.8、`n_jobs=1`）训练/预测。
3. `model/walk_forward.py`：季度重训、expanding window（最少 3 年）、purge 20 日/embargo 5 日、最近 3 vintage 概率平均。
4. `model/calibration.py`：valid 上 isotonic 校准；输出校准曲线/斜率/Brier。
5. `artifacts/model/predictions_oos.parquet`（§3.4，仅 dev/valid）、`model_card.md`、`calibration.json`、`feature_importance.csv`、`auc_by_fold.csv`、`manifest.json`。
6. 测试：无 holdout 读取、无未来数据、特征预处理只在训练集拟合、概率范围 [0,1]。

## 要求

- 事件样本只来自 `trend_candidates_dev_valid.parquet`；`split` 过滤；不得读 holdout。
- 样本权重用 T02 的 `event_weight`；标签用 `label_barrier`。
- 特征只用 T02 最终 12–14 个 `f_*`；不临时加特征（要加先回 T02 走单因子/泄漏五关）。
- 模型选择只看 valid：scorecard vs logistic vs LightGBM；挑战者需在 valid 上 AUC 提升 ≥0.01 且校准不差才采用。
- 季度重训：训练窗口 expanding；每个 fold 重新拟合 winsorize/中性化/校准；禁止用未来 fold 数据。
- 特征符号/SHAP 检查：与 `feature_dictionary` 经济符号一致；不稳定特征在 `model_card.md` 标注。
- 产出 `p_raw` 与 `p_calibrated`；默认 `p_calibrated` 供 T05 使用。
- 不写 holdout 预测；不调 p_threshold 到最优（T05 在 valid 上选）。

## 验收标准

- OOS AUC 0.55–0.60（>0.65 先查泄漏）；top decile lift 1.2–1.5；Brier 改善 3–8%；校准斜率 0.8–1.2。
- 特征重要性/SHAP 符号稳定；跨 fold AUC 波动可解释。
- 泄漏五关通过；无 holdout 访问；训练/预测可复现（固定种子）。
- 内存 <4GB；模型文件 <10MB；运行 <10 分钟（dev/valid）。
- AUC<0.53 或 lift<1.1：退回 scorecard 或写报告停止，不硬上。

## 非目标

- 不做组合构建、不做回测、不做 holdout 评估（T08 负责）。
- 不引入外部数据/新特征。
