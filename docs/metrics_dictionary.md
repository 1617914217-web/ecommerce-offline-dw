# 指标字典

> 版本：v1.0 | 更新日期：2026-11-28

本文档定义项目中所有 ADS 层输出指标的精确口径，包含计算公式、粒度、过滤条件和可加性说明。指标均以 `dt`（自然日）为报表时间粒度。

| 指标名称 | 英文名 | 计算公式 | 粒度 | 过滤条件 | 时间口径 | 可加性说明 | 所属层级 |
|----------|--------|----------|------|----------|----------|------------|----------|
| GMV | Gross Merchandise Volume | `SUM(order_amount)` | dt 日 | `order_status != 'cancelled'`，含优惠后实际成交金额 | 按 `order_time` 统计 | 可加 — 可对任意维度直接 SUM | ADS |
| 支付金额 | Payment Amount | `SUM(payment_amount)` | dt 日 | `payment_status = 'success'` | 按 `payment_time` 统计 | 可加 — 可对任意维度直接 SUM | ADS |
| 支付转化率 | Payment Conversion Rate | `COUNT(DISTINCT payment_user) / COUNT(DISTINCT order_user)` | dt 日 | 分子：`payment_status = 'success'`，分母：`order_status != 'cancelled'`，两个用户集合分别按各自事件时间取当日 | 分子按 `payment_time`，分母按 `order_time` | 不可加 — 分子分母需分别聚合后计算，跨日不能直接 AVG | ADS |
| 退款率 | Refund Rate | `SUM(refund_amount) / SUM(payment_amount)` | dt 日 | 分子：`refund_status = 'completed'`，分母：`payment_status = 'success'` | 分子按 `refund_complete_time`，分母按 `payment_time` | 不可加 — 比率类指标，需分子分母分别聚合 | ADS |
| 发货及时率 | Shipment Timeliness | `COUNT(shipped_on_time) / COUNT(should_ship)` | dt 日 | `logistics_node = 'shipped'`，其中 `shipped_on_time` 满足 `node_time - order_time <= 2 days` | 按 `node_time` 统计 | 不可加 — 比率类指标 | ADS |
| 客单价 | Customer Unit Price | `SUM(payment_amount) / COUNT(DISTINCT payment_user)` | dt 日 | `payment_status = 'success'` | 按 `payment_time` 统计 | 不可加 — 比率类 + 去重分母 | ADS |
| 订单数 | Order Count | `COUNT(DISTINCT order_id)` | dt 日 | `order_status != 'cancelled'` | 按 `order_time` 统计 | 半可加 — 单日可加但跨日 SUM 会产生重复（同订单跨天时） | ADS |
| 退款金额 | Refund Amount | `SUM(refund_amount)` | dt 日 | `refund_status = 'completed'` | 按 `refund_complete_time` 统计 | 可加 — 可对任意维度直接 SUM | ADS |
| 下单用户数 | Order User Count | `COUNT(DISTINCT user_id)` | dt 日 | `order_status != 'cancelled'` | 按 `order_time` 统计 | 不可加 — 去重指标，跨日不能直接 SUM | ADS |

---

## 可加性分类说明

| 类型 | 英文 | 说明 | 本项目示例 |
|------|------|------|------------|
| 可加 | Additive | 可对任意维度直接 SUM，跨时间、跨地区、跨品类均有意义 | GMV、支付金额、退款金额 |
| 半可加 | Semi-additive | 可在部分维度上 SUM，但不能在所有维度上聚合。典型场景：订单级金额在明细表中对同一订单的多行不能重复累加，需按订单粒度先去重再 SUM | 订单数（跨日需去重）、库存快照金额 |
| 不可加 | Non-additive | 比率、均价、去重计数等需分子分母分别聚合后再计算，直接 SUM 结果无业务意义 | 支付转化率、退款率、客单价、下单用户数 |

### 开发建议

- **可加指标**：在 DWS 层预聚合到主题日表，ADS 层直接从 DWS 取用。
- **半可加指标**：在 ADS 层明确标注聚合维度限制，消费端 BI 配置时需注意。
- **不可加指标**：ADS 层输出时应保留分子和分母的原始聚合值，由 BI 层计算最终比率，避免上游丢失信息。

> 例：ADS `payment_conversion` 表输出 `payment_user_count` 和 `order_user_count`，不输出预计算比率，让 Superset 等 BI 工具在查询时做除法。
