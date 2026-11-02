# archive/legacy_akshare — 已停用的旧版链路

这里是从仓库根目录移入的 v1 代码（AKShare 选股 + 定时邮件），**不要再修改或依赖**。

## 为什么归档

- `email_job.py` 依赖 `from utils import ...` / `from api import ...` / `from logger import logger`，
  而仓库根目录从来没有这些模块（它们只存在于 `investment-qlib/src/qlib_project/` 下），
  因此该脚本在当前仓库结构下 **ImportError，无法运行**。
- `test.py` 只是 `email_job` 的临时调试入口。
- 两个 `requirements*.txt` 是这套旧链路的依赖（akshare / tushare / openpyxl 等），
  `requirements.txt` 原为 UTF-16LE 编码，`pip install -r` 会直接解析失败，已转成 UTF-8。

## 现行替代

| 旧 | 新 |
|---|---|
| `email_job.py` 选股 + 发邮件 | `investment-qlib/src/qlib_project/scripts/run_daily_predict.py` |
| 根 `requirements.txt` | `investment-qlib/requirements.txt` |
| akshare 实时行情 | Qlib bin 数据 + `source/qlib_bin` |

代码本身仍在 git 历史里，需要追溯时 `git log --follow archive/legacy_akshare/email_job.py`。
