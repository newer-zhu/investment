# rart-ml/configs

- 放 YAML 配置：`base.yaml`（v1 默认）、`dev.yaml`、`valid.yaml`、`holdout.yaml`（holdout 由 T08 使用）。
- 必备键见 `CONTRACTS.md` §5；不得放密钥/Token/邮箱密码（走 `.env` 或 `config.ini`）。
- 配置改动必须记录在 `handoffs/T0X.md` 与产物 `manifest.json`（config_hash）。
- 不得为追收益在 holdout 上调参。
