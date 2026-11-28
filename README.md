# 电商离线数仓项目

离线电商数据仓库，覆盖订单、支付、退款、物流四个业务域。用 Python 生成 Parquet 模拟 CDC 增量批次，PySpark 分层加工 ODS → DWD → DWS → ADS，维度表支持 SCD Type 2 拉链，事实表按业务粒度拆分。

## 运行环境

- Windows / macOS / Linux
- Python 3.10+
- Java 17+（PySpark 依赖，会自动从 IntelliJ / PyCharm / Microsoft JDK 检测 `JAVA_HOME`）

## 项目结构

```
ecommerce_offline_dw/
├── config/                  # 路径 & Spark 会话配置
│   ├── settings.py
│   └── __init__.py
├── data_generator/          # 业务数据 & 行为日志生成（Faker + Pandas）
│   ├── business_data.py     # 订单、支付、退款、物流基础数据
│   ├── behavior_logs.py     # 模拟用户行为日志
│   └── cdc_simulator.py     # CDC 增量批次仿真（含重复、迟到、边界）
├── ods/                     # ODS 层加载器
│   └── loader.py
├── dwd/                     # DWD 层：维度 SCD2 + 事实表粒度化
│   ├── dim_*.py             # 维度表构建
│   └── order_detail / payment / refund / logistics.py
├── dws/                     # DWS 层：主题日汇总
│   ├── user_daily.py
│   ├── product_daily.py
│   ├── store_daily.py
│   └── region_daily.py
├── ads/                     # ADS 层：报表数据集
│   ├── gmv_daily.py
│   ├── payment_conversion.py
│   ├── refund_rate.py
│   ├── shipment_timeliness.py
│   └── customer_unit_price.py
├── pipeline/                # 管线编排入口
│   └── run_pipeline.py
├── docs/                    # 文档
│   └── metrics_dictionary.md
├── data/                    # 生成的原始数据（.gitignore）
├── outputs/                 # 各层输出 Parquet（.gitignore）
├── requirements.txt
└── README.md
```

## 数据架构

```
Source (Python Parquet + JSONL)
  │
  ▼
ODS  ── 保留源数据形态，增加 ingest_time / source / batch_id
  │     不做业务含义转换
  ▼
DWD  ── 清洗去重、字段统一、SCD2 拉链表（用户 / 商品 / 店铺）
  │     事实表按业务粒度拆分，每张表粒度明确
  ▼
DWS  ── 主题汇总：用户日 / 商品日 / 店铺日 / 地区日
  │     可复用的中间汇总层
  ▼
ADS  ── 报表数据集：GMV / 支付转化率 / 退款率 / 发货及时率 / 客单价
```

## 数据模型

### 维度表

| 表名 | 类型 | 主键 | 说明 |
|------|------|------|------|
| dim_date | 普通维 | dt | 日期维度，含年/季/月/周/是否周末等 |
| dim_region | 普通维 | region_id | 地区维度，含省/市/区三级 |
| dim_user | SCD2 | user_sk (代理键) + user_id | 用户维度，等级和收货地区变更时拉链 |
| dim_product | SCD2 | product_sk + product_id | 商品维度，价格/类目变更时拉链 |
| dim_store | SCD2 | store_sk + store_id | 店铺维度，状态/等级变更时拉链 |
| dim_channel | 普通维 | channel_id | 渠道维度，来源/终端类型 |

### 事实表

| 表名 | 粒度 | 去重键 | 外键 | 时间字段 |
|------|------|--------|------|----------|
| dwd_order_detail | 一行 = 一个订单中的一个商品明细 | order_id + sku_id + batch_id | user_sk, product_sk, store_sk, region_id, channel_id, dt | order_time |
| dwd_payment | 一行 = 一笔支付记录 | payment_id + batch_id | order_id, user_sk, dt | payment_time |
| dwd_refund | 一行 = 一笔退款申请 | refund_id + batch_id | order_id, payment_id, user_sk, dt | apply_time, complete_time |
| dwd_logistics | 一行 = 一个物流节点事件 | logistics_id + node + batch_id | order_id, user_sk, dt | node_time |

### 分区策略

- ODS / DWD / DWS / ADS 均按 `dt`（日期）分区，便于按天增量更新和回溯。
- 每层额外保留 `batch_id` 字段，用于 CDC 批次溯源和重复数据定位。

## 快速开始

```bash
# 安装依赖
pip install -r requirements.txt

# 运行完整管线（生成数据 + ETL）
python pipeline/run_pipeline.py

# 跳过数据生成，仅跑 ETL
python pipeline/run_pipeline.py --skip
```

## 扩展计划

- **Kafka** 接入行为日志流，按小时或天落入 ODS
- **Flume** 日志采集到 HDFS / 本地兼容存储
- **Hive** 外部表挂载 Parquet，配合 Spark SQL 交互式查询
- **Superset / BI** 看板连接 ADS 层输出
- **Iceberg** 表格式，支持时间旅行和增量读取
- **Flink / Spark Streaming** 实时计算链路

## 免责声明

本项目仅供学习交流使用，不构成任何生产环境建议。
