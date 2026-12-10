# data 目录

这个目录放你的 DuckDB 数据文件，**不会进入版本库**（见 `.gitignore`）。

| 文件 | 作用 | 必需 |
|---|---|---|
| `quant.duckdb` | 行情仓库（只读）：日K、指数、财务、资金流、复权因子 | 是 |
| `bt_results.duckdb` | 结果库（可写）：回测结果、交易记录、自定义因子、生命周期 | 否，后端会自动创建 |
| `factor_source/` | 因子源 parquet 目录，后端每 10 分钟扫描一次 | 否 |

## 准备数据

```bash
# 方式一：复制已有库
cp /path/to/your/quant.duckdb ./data/quant.duckdb

# 方式二：从零接入（详见 docs/数据接入指南.md）
python backend/scripts/sync_stock_list.py
python backend/scripts/sync_trading_calendar.py --apply
python backend/scripts/qmt_kline_sync.py --full
...
```

## 注意

- 不要把 `*.duckdb` 提交到 Git；
- 行情库默认以**只读**方式打开，业务代码无法写入；
- 结果库与行情库分离，回测产物不会污染行情源。
