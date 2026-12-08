-- =============================================================================
-- 核心 6 指标 × 3 粒度 × 7 周期（指标矩阵，一次算全）
-- 对应《文档/指标字典.md》§4 粒度 × 周期矩阵
-- 引擎：Doris（读取 dws.v_order_dedup，视图定义见 数据质量校验.sql 第 0 节）
--
-- 口径（与 指标.sql 完全一致，逐项可对）：
--   冒发率 bubble_rate = 呼叫数(status>=1) / 冒泡数(全表)
--   接单率 accept_rate = 接单数(status>=2) / 呼叫数(status>=1)      -- 历史名"呼叫率"
--   取消率 cancel_rate = status in (8,9) 单量 / 冒泡数
--   补贴率 subsidy_rate= sum(estimated-actual) / nullif(sum(actual),0)，且 actual>0
--   ASP    asp         = avg(estimated_amount) where status>=1
--   实际支付 gmv_actual = sum(actual_amount)
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 0. 结果表：指标立方体（一行 = 一个周期 × 一个粒度 × 一个时间桶）
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ads.metric_cube_6 (
    period_name   VARCHAR(16)    COMMENT '周期：1min/5min/10min/30min/1h/1d/1M',
    bucket_start  DATETIME       COMMENT '时间桶起点（1M 时为当月 1 日 00:00:00）',
    dim_type      VARCHAR(16)    COMMENT '粒度：平台/城市/活动',
    dim_value     VARCHAR(255)   COMMENT '粒度取值，平台固定为 ALL',
    order_cnt     BIGINT         COMMENT '订单量（冒泡数）',
    bubble_rate   DECIMAL(10,4)  COMMENT '冒发率',
    accept_rate   DECIMAL(10,4)  COMMENT '接单率',
    cancel_rate   DECIMAL(10,4)  COMMENT '取消率',
    subsidy_rate  DECIMAL(10,4)  COMMENT '补贴率',
    asp           DECIMAL(12,2)  COMMENT '预估平均流水',
    gmv_actual    DECIMAL(16,2)  COMMENT '实际支付金额',
    etl_time      DATETIME       COMMENT '计算时间'
) ENGINE=OLAP
DUPLICATE KEY(period_name, bucket_start, dim_type, dim_value)
COMMENT '核心 6 指标 × 3 粒度 × 7 周期'
DISTRIBUTED BY HASH(period_name, dim_type) BUCKETS 4
PROPERTIES ("replication_allocation" = "tag.location.default: 1");


-- -----------------------------------------------------------------------------
-- 1. 指标矩阵计算（一次扫描，CROSS JOIN 周期维 × 粒度维）
--    说明：逻辑上产生 7×3=21 个组合，单次聚合即可；数据量大时按周期拆成 7 个
--          INSERT（见文件末尾「生产建议」），结果完全等价。
-- -----------------------------------------------------------------------------
INSERT INTO ads.metric_cube_6
WITH base AS (
    -- 订单明细（已按 order_id 去重，避免宽表重复行污染）
    SELECT order_id, city, activity_name, start_time, status,
           estimated_amount, actual_amount
    FROM dws.v_order_dedup
    WHERE start_time >= DATE_SUB(CURRENT_DATE(), 90)   -- 按需裁剪时间窗
),
periods AS (
    SELECT '1min'  AS period_name, CAST(60        AS BIGINT) AS sec
    UNION ALL SELECT '5min',  CAST(300       AS BIGINT)
    UNION ALL SELECT '10min', CAST(600       AS BIGINT)
    UNION ALL SELECT '30min', CAST(1800      AS BIGINT)
    UNION ALL SELECT '1h',    CAST(3600      AS BIGINT)
    UNION ALL SELECT '1d',    CAST(86400     AS BIGINT)
    UNION ALL SELECT '1M',    CAST(NULL      AS BIGINT)   -- 月用自然月表达式，不按秒取桶
),
dims AS (
    SELECT '平台' AS dim_type UNION ALL
    SELECT '城市' UNION ALL
    SELECT '活动'
),
cuberows AS (
    SELECT
        p.period_name,
        CASE WHEN p.sec IS NULL
             THEN DATE_FORMAT(o.start_time, '%Y-%m-01 00:00:00')                      -- 自然月
             ELSE FROM_UNIXTIME(FLOOR(UNIX_TIMESTAMP(o.start_time) / p.sec) * p.sec)   -- 固定秒桶
        END AS bucket_start,
        d.dim_type,
        CASE d.dim_type
             WHEN '城市' THEN COALESCE(o.city, '未知')
             WHEN '活动' THEN COALESCE(o.activity_name, '无活动')
             ELSE 'ALL'
        END AS dim_value,
        o.order_id, o.status, o.estimated_amount, o.actual_amount
    FROM base o
    CROSS JOIN periods p
    CROSS JOIN dims d
)
SELECT
    period_name,
    bucket_start,
    dim_type,
    dim_value,
    COUNT(*)                                                                        AS order_cnt,
    ROUND(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END)
          / NULLIF(SUM(1.0), 0), 4)                                                 AS bubble_rate,
    ROUND(SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
          / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0), 4)         AS accept_rate,
    ROUND(SUM(CASE WHEN status IN (8, 9) THEN 1.0 ELSE 0.0 END)
          / NULLIF(SUM(1.0), 0), 4)                                                 AS cancel_rate,
    ROUND(SUM(CASE WHEN actual_amount > 0 THEN estimated_amount - actual_amount ELSE 0 END)
          / NULLIF(SUM(CASE WHEN actual_amount > 0 THEN actual_amount ELSE 0 END), 0), 4) AS subsidy_rate,
    ROUND(SUM(CASE WHEN status >= 1 THEN estimated_amount ELSE 0 END)
          / NULLIF(SUM(CASE WHEN status >= 1 THEN 1 ELSE 0 END), 0), 2)             AS asp,
    ROUND(SUM(actual_amount), 2)                                                    AS gmv_actual,
    NOW()                                                                           AS etl_time
FROM cuberows
GROUP BY period_name, bucket_start, dim_type, dim_value;


-- -----------------------------------------------------------------------------
-- 2. 结果校验
-- -----------------------------------------------------------------------------

-- 2.1 组合完整性：7 周期 × 3 粒度 = 21 个组合，每个组合都应有多行（≥桶数）
SELECT period_name, dim_type, COUNT(*) AS rows_cnt, COUNT(DISTINCT bucket_start) AS buckets
FROM ads.metric_cube_6
GROUP BY period_name, dim_type
ORDER BY period_name, dim_type;

-- 2.2 与 指标.sql 的单点对账：1d × 平台 应与原 SQL 一致（容差 0）
SELECT period_name, bucket_start, bubble_rate, accept_rate, cancel_rate, subsidy_rate, asp, gmv_actual
FROM ads.metric_cube_6
WHERE period_name = '1d' AND dim_type = '平台'
ORDER BY bucket_start DESC
LIMIT 5;
-- 原 SQL 对照：
--   select year(start_time),month(start_time),day(start_time),
--          sum(case when status>=2 then 1.0 else 0.0 end)/sum(case when status>=1 then 1.0 else 0.0 end)
--   from dws.v_order_dedup group by 1,2,3;

-- 2.3 粒度汇总一致性：同一时间桶下，各城市指标之和不能直接相加（比率类不可加），
--     但 order_cnt 必须守恒 —— 用这行断言"城市明细没丢单"
SELECT a.period_name, a.bucket_start,
       a.city_orders, b.platform_orders,
       a.city_orders - b.platform_orders AS gap
FROM (
    SELECT period_name, bucket_start, SUM(order_cnt) AS city_orders
    FROM ads.metric_cube_6 WHERE dim_type = '城市'
    GROUP BY period_name, bucket_start
) a
JOIN (
    SELECT period_name, bucket_start, order_cnt AS platform_orders
    FROM ads.metric_cube_6 WHERE dim_type = '平台'
) b ON a.period_name = b.period_name AND a.bucket_start = b.bucket_start
WHERE a.city_orders <> b.platform_orders
LIMIT 20;
-- 期望：0 行（城市粒度把 NULL 归到"未知"，所以总和必须等于平台）


-- -----------------------------------------------------------------------------
-- 3. 生产建议
-- -----------------------------------------------------------------------------
-- 1) 数据量 > 1 亿行时，把第 1 节按周期拆成 7 个 INSERT（periods 只留一行），
--    避免 21 倍逻辑行放大带来的 CPU 开销；调度上 1min/5min 走实时，1d/1M 走 T+1。
-- 2) ads 表按 period_name + 分区日期做分区（PARTITION BY RANGE(bucket_start)），
--    只保留近 90 天明细，历史按月聚合。
-- 3) 比率类指标不可跨粒度/跨周期相加，看板端必须重新聚合（活跃度、留存同理）。
-- 4) 新增指标时：先在 文档/指标字典.md 定义分子分母，再到本文件加一列，最后同步看板。
-- -----------------------------------------------------------------------------
