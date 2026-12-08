# 网约车实时数据仓库

基于 **Flink CDC + Paimon + Doris + Dinky** 的网约车实时数据仓库项目，覆盖 ODS、DIM、DWD、DWS 四层建模，并实现 13 项核心业务指标。

## 项目简介

项目以 MySQL 中的网约车业务库为数据源，通过 Flink CDC 实时采集到 Paimon ODS 层，再逐层加工到 DIM、DWD、DWS，最终将订单宽表写入 Doris，供指标查询和 BI 分析使用。

主要包含：

- 8 张 ODS 采集表：乘客、司机、订单、流水、评价、投诉、活动、奖品
- 4 张 DIM 维度表：乘客、司机、活动、奖品
- 4 张 DWD 明细表：订单、流水、评价、投诉
- 1 张 DWS 订单宽表
- 13 项指标 SQL（核心 6 指标覆盖 3 粒度 × 7 周期）
- **指标字典**（口径唯一来源）、**踩坑记录**（可逐条复核）、**数据质量校验**、**倾斜治理** SQL
- Paimon、Dinky 环境搭建文档

## 技术栈

| 组件 | 用途 |
|---|---|
| MySQL | 网约车业务源库 |
| Flink CDC | 实时采集 MySQL 变更数据 |
| Apache Paimon | ODS/DIM/DWD 流式湖仓存储 |
| Apache Doris | DWS 宽表存储与 OLAP 查询 |
| Dinky | Flink SQL 开发与提交平台 |
| HDFS | Paimon  warehouse 存储 |
| Hive | Paimon 元数据/离线查询 |

参考版本：Hadoop 3.1.3、Hive 3.1.3、Flink 1.18、Paimon 1.1、Dinky 1.1.0、MySQL 5.7+。

## 架构

```mermaid
flowchart LR
    A[MySQL 业务库] -->|Flink CDC| B[Paimon ODS]
    B --> C[Paimon DIM]
    B --> D[Paimon DWD]
    C --> E[DWS 订单宽表]
    D --> E
    E --> F[Doris]
    F --> G[指标查询 / BI]
```

## 分层设计

| 层级 | 说明 | 主要表 |
|---|---|---|
| ODS | 贴源层，Flink CDC 实时采集 MySQL 数据 | `ods_passenger`、`ods_driver`、`ods_order`、`ods_record`、`ods_review`、`ods_complaint`、`ods_activity`、`ods_prize` |
| DIM | 一致性维度层 | `dim_passenger`、`dim_driver`、`dim_activity`、`dim_prize` |
| DWD | 明细层，做字段清洗和规范化 | `dwd_order`、`dwd_record`、`dwd_review`、`dwd_complaint` |
| DWS | 宽表层，面向分析场景 | `dws_order_wide` |
| 指标 | 基于 DWS 宽表的业务指标 | 冒发率、呼叫率、补贴率、ASP、取消率等 |

## 目录结构

```text
.
├─ README.md
├─ .gitignore
├─ 数据贴源层ODS/          # 8 张 ODS 采集 SQL
├─ 一致性维表层DIM/        # 4 张 DIM ETL SQL
├─ 明细层DWD/              # 4 张 DWD ETL SQL
├─ 宽表dws和指标/          # DWS 订单宽表 + 指标 SQL + 校验/治理 SQL
├─ 文档/                   # 指标字典、踩坑记录、项目要点索引
├─ 环境配置/               # Paimon、Dinky 搭建文档
├─ 数据/README.md          # 原始数据说明（trip.sql 不入库）
├─ 实时数据仓库--网约车.docx
└─ 宽表设计.xlsx
```

### 宽表dws和指标/ 说明

| 文件 | 作用 |
|---|---|
| `订单宽表.sql` | Doris 宽表 DDL + Flink 写入（lookup join 4 张维表） |
| `订单宽表_去重修正.sql` | 修复券流水一对多 JOIN 导致的行放大（可选替换版） |
| `指标.sql` | 13 项指标 SQL（历史版本，按指标编号组织） |
| `指标_多维多周期.sql` | 核心 6 指标 × 3 粒度 × 7 周期，一次算全 |
| `数据质量校验.sql` | 口径双算、行放大检测、空值/异常断言、实时离线对数 |
| `倾斜治理.sql` | 倾斜检测、广播小维表、加盐两阶段聚合 |

### 文档/ 说明

| 文件 | 作用 |
|---|---|
| `指标字典.md` | 13 项指标的分子/分母/状态位/边界处理，口径唯一来源 |
| `踩坑记录.md` | 13 条实施期问题：现象 → 根因 → 处理 → 验证，附证据位置 |
| `项目要点索引.md` | 「说法 → 仓库证据 → 复核方式」对照表，含 30 秒速览与常见追问答法 |

## 数据说明

仓库**不包含** `数据/trip.sql`（约 73.7 MB 的 MySQL 脱敏数据），避免仓库体积过大。脱敏数据已发布到 GitHub Releases：

- Release 页面：https://github.com/windy662/ride-hailing-dw/releases/tag/v1.0.0
- 直接下载：https://github.com/windy662/ride-hailing-dw/releases/download/v1.0.0/trip.sql
- SHA256：`a9293d8f08362a3b15bb25c2f247591ed341cd46c1d84cb02e8e21bd00bfed2f`
- 文件大小：77,265,734 字节（约 73.7 MB）

> 发布版已脱敏：姓名、手机号、邮箱、地址、起终点、驾照号、投诉/评价文本、员工昵称等均已替换；主键、外键、城市、金额、状态、时间保留，ETL 关联关系不变。

本地运行时：

1. 把 `trip.sql` 放到 `数据/` 目录下；
2. 在 MySQL 中创建 `trip` 库；
3. 导入数据：

```sql
CREATE DATABASE IF NOT EXISTS trip DEFAULT CHARACTER SET utf8mb4;
USE trip;
SOURCE 数据/trip.sql;
```

数据表包括：`activity`、`complaint`、`driver`、`order`、`passenger`、`prize`、`record`、`review`。

## 环境准备

1. 启动 Hadoop/HDFS、Hive、Flink、Doris、Dinky、MySQL；
2. 参考 `环境配置/Paimon.md` 配置 Flink 与 Paimon；
3. 参考 `环境配置/Dinky1.1搭建.md` 启动 Dinky；
4. 将 SQL 中的 `master`、`YOUR_PASSWORD` 替换为实际环境的主机和密码；
5. 确认 Paimon warehouse 路径与 SQL 中一致（默认 `hdfs://master:9000/data/paimon`）。

> 不要直接把真实密码提交到 Git。仓库中的 `YOUR_PASSWORD` 只是占位符。

## 运行顺序

建议按以下顺序在 Dinky / Flink SQL 中执行：

1. `数据贴源层ODS/*.sql`：创建 Paimon catalog、ODS 表并启动 CDC 写入；
2. `一致性维表层DIM/*.sql`：构建 4 张维度表；
3. `明细层DWD/*.sql`：构建 4 张明细表；
4. `宽表dws和指标/订单宽表.sql`：创建 Doris 宽表并写入 DWS；
   > 若宽表被券流水/投诉一对多 JOIN 放大，改用 `订单宽表_去重修正.sql`（先聚合附表再关联）。
5. `宽表dws和指标/数据质量校验.sql`：**先跑第 2 节确认 `fanout = 1.000`**，再看指标；
6. `宽表dws和指标/指标.sql`：单指标查询（历史版）；
7. `宽表dws和指标/指标_多维多周期.sql`：核心 6 指标 × 3 粒度 × 7 周期，落 `ads.metric_cube_6`；
8. `宽表dws和指标/数据质量校验.sql` 第 1、3、4、5 节：口径双算 + 断言 + 实时离线对数，作为日常巡检。

## 指标清单

| 编号 | 指标 | 说明 |
|---|---|---|
| 1 | 冒发率 ⭐ | 发起呼叫的订单占比（`status>=1` / 全部订单） |
| 2 | 接单率 ⭐（历史名"呼叫率"） | 接单订单占呼叫订单比例（`status>=2` / `status>=1`） |
| 3 | 补贴率 ⭐ | 券抵扣金额 / 实际支付金额（`nullif` 防除零，仅算 `actual_amount>0`） |
| 4 | ASP ⭐ | 预估平均流水（`avg(estimated_amount)`，`status>=1`） |
| 5 | 实际支付 ⭐ | 实际支付金额汇总 |
| 6 | 司机接单率 | 接单司机数 / 呼叫订单数（**人/单口径**，量纲不同，仅看趋势） |
| 7 | 乘客满意度 | 评价评分均值（仅 `rating>0`） |
| 8 | 取消率 ⭐ | `status in (8, 9)`，即司机取消/乘客取消 |
| 9 | 平均乘坐时长 | 当前用 `trip_time` 近似，等待时间字段待补充 |
| 10 | 乘客活跃度 | 去重活跃乘客数（不可跨周期相加） |
| 11 | 司机活跃度 | 去重活跃司机数（不可跨周期相加） |
| 12 | 乘客次日留存率 | 按自然日 +1 简化计算 |
| 13 | 司机次日留存率 | 按自然日 +1 简化计算 |

> ⭐ = 核心 6 指标，可跨平台/城市/活动 3 个粒度、1min~1M 7 个周期计算，见 `宽表dws和指标/指标_多维多周期.sql`。
> 每个指标的分子、分母、状态位过滤、边界处理见 **`文档/指标字典.md`**（口径唯一来源）。

## 设计文档

- `文档/指标字典.md`：**指标口径字典**（13 项指标的分子/分母/状态位/边界处理 + 口径分歧定稿）
- `文档/踩坑记录.md`：**踩坑记录**（13 条：现象 → 根因 → 处理 → 验证，含证据位置）
- `文档/项目要点索引.md`：说法 → 仓库证据 → 复核方式对照表
- `实时数据仓库--网约车.docx`：项目整体设计与说明
- `宽表设计.xlsx`：DWS 宽表字段设计
- `环境配置/Paimon.md`：Paimon 集成与示例
- `环境配置/Dinky1.1搭建.md`：Dinky 1.1.0 搭建步骤

## 数据质量与治理

- `宽表dws和指标/数据质量校验.sql`：接单率双口径对账、宽表行放大检测、空值/异常断言、实时 vs 离线双向对数
- `宽表dws和指标/倾斜治理.sql`：倾斜检测、广播小维表、热点 key 加盐两阶段聚合
- `宽表dws和指标/订单宽表_去重修正.sql`：一单多券导致 JOIN 放大（金额重复计算）的修复版宽表构建

## 已知简化与后续优化

- 指标 9 目前用 `trip_time`（`end_time - start_time`）近似“平均乘坐时长”，真实“平均等待时间”需要补充上车时间字段；
- 指标 12/13 的次日留存按自然日 +1 简化，跨月、跨年场景需用日期维度表处理；
- 宽表 `DUPLICATE KEY` 模型对重复写入不免疫，依赖 checkpoint + Doris label 幂等，详见踩坑记录 K11；
- 大文件（Dinky 安装包、Paimon Hive Connector）不纳入仓库，请从官方渠道下载。

## 作者

GitHub：[@windy662](https://github.com/windy662)
