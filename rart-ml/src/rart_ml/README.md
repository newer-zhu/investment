# rart-ml/src

Python 包根：`rart_ml`。运行时设置 `PYTHONPATH=/Users/zhuhongduo/Code/investment/rart-ml/src`，或由 `rart-ml/pyproject.toml` 安装（由 T01 创建/维护）。

- 模块目录与 Owner 见各子目录 `README.md`。
- 只改自己负责的模块；跨模块工具先放本模块，复用后再提议提升到 `common/`。
- 不写 `if __name__` 之外的顶层副作用；qlib 初始化必须 `kernels=1`，入口加 `if __name__ == "__main__":`。
