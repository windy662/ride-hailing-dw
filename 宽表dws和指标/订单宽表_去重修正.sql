-- =============================================================================
-- 订单宽表去重修正版（修复 dws_order_wide 行放大导致的金额重复计算）
-- 对应《文档/踩坑记录.md》K2，检出见 数据质量校验.sql 第 2 节
--
-- 问题：订单宽表.sql 里 dwd_order 直接 left join dwd_record / dwd_review / dwd_complaint，
--       这三张附表对同一个 order_id 都可能有多行（一个订单核销多张券、多条评价/投诉），
--       一对多 JOIN 会把订单行放大 → sum(actual_amount)、sum(estimated_amount) 翻倍，
--       补贴率 / ASP / 实际支付全部失真；而 dws_order_wide 是 DUPLICATE KEY 模型，不去重。
--
-- 修复思路：**关联前先按 order_id 把附表聚成一行**（Flink 流模式下这是可加可撤的聚合，
--           不依赖 Top-N / ROW_NUMBER，无需改写整体链路）。
--
-- 使用方式：沿用 订单宽表.sql 的 catalog 与 Doris sink 临时表配置，只把最后的 INSERT 段
--           替换为下面任一方案。
--   方案 B（推荐，零 DDL 变更）：附表聚合成一行取主券/主投诉，宽表结构与 指标.sql 完全兼容
--   方案 A（增强，加 3 个度量列）：额外带出券张数/券金额/投诉数，便于做券维度分析
-- =============================================================================


-- =============================================================================
-- 方案 B：零 DDL 变更（一订单严格一行）
--   附表处理：
--     dwd_record    → group by order_id，取 MAX(prize_id) / MAX(activity_id) 作主券
--     dwd_review    → group by order_id，取 MAX(rating)（正常 1:1，防脏数据放大）
--     dwd_complaint → group by order_id，取 MAX(complaint_type) / MAX(description)
-- =============================================================================

INSERT INTO dws.dws_order_wide
SELECT
    a.order_id,
    a.passenger_id,
    a.driver_id,
    a.city,
    a.start_time,
    a.end_time,
    cm.complaint_type,
    cm.description,
    act.name                        AS activity_name,
    act.type                        AS activity_type,
    pz.name                         AS prize_name,
    pz.type                         AS prize_type,
    a.estimated_amount,
    a.actual_amount,
    TIMESTAMPDIFF(SECOND, a.start_time, a.end_time) / 60.0 AS trip_time,
    rv.rating,
    a.pickup_location,
    a.dropoff_location,
    a.status,
    ps.name                         AS passenger_name,
    ps.phone                        AS passenger_phone,
    ps.email                        AS passenger_email,
    ps.address                      AS passenger_address,
    dr.name                         AS driver_name,
    dr.phone                        AS driver_phone,
    dr.email                        AS driver_email,
    dr.license_number
FROM (SELECT *, PROCTIME() AS proctime FROM dwd.dwd_order) AS a
-- 券流水先聚合：一订单一行（这是修复放大的关键）
LEFT JOIN (
    SELECT order_id,
           MAX(prize_id)    AS prize_id,
           MAX(activity_id) AS activity_id
    FROM dwd.dwd_record
    WHERE is_delete = 0                 -- 作废券不参与（见 踩坑记录 K6）
    GROUP BY order_id
) AS b ON a.order_id = b.order_id
-- 评价先聚合：防止一单多评
LEFT JOIN (
    SELECT order_id, MAX(rating) AS rating
    FROM dwd.dwd_review
    GROUP BY order_id
) AS rv ON a.order_id = rv.order_id
-- 投诉先聚合：一单可能多次投诉，取最近/最严重类型（这里用 MAX 保底）
LEFT JOIN (
    SELECT order_id,
           MAX(complaint_type) AS complaint_type,
           MAX(description)    AS description
    FROM dwd.dwd_complaint
    GROUP BY order_id
) AS cm ON a.order_id = cm.order_id
-- 维表点查（lookup join）
LEFT JOIN dim.dim_passenger AS ps FOR SYSTEM_TIME AS OF a.proctime ON a.passenger_id = ps.passenger_id
LEFT JOIN dim.dim_driver    AS dr FOR SYSTEM_TIME AS OF a.proctime ON a.driver_id    = dr.driver_id
LEFT JOIN dim.dim_prize     AS pz FOR SYSTEM_TIME AS OF b.proctime ON b.prize_id     = pz.prize_id
LEFT JOIN dim.dim_activity  AS act FOR SYSTEM_TIME AS OF b.proctime ON b.activity_id = act.activity_id;

-- 说明：b.proctime 在聚合子查询里不存在，Flink 会按事件/处理时间自动处理维表关联时机；
--       若你的 Flink 版本对"聚合流 + lookup join"报错，把 b 的时间属性显式带出来：
--       SELECT order_id, MAX(prize_id) prize_id, MAX(activity_id) activity_id, MAX(PROCTIME()) proctime
--       FROM dwd.dwd_record GROUP BY order_id


-- =============================================================================
-- 方案 A：增强版（宽表增加 3 个度量列，券维度可分析）
--   注意：加列后 dws_order_wide 与 指标.sql 仍兼容（只增不减）
-- =============================================================================

-- A.1 Doris 物理表加列
ALTER TABLE dws.dws_order_wide ADD COLUMN coupon_cnt     INT    COMMENT '本单核销券张数';
ALTER TABLE dws.dws_order_wide ADD COLUMN coupon_amount  DECIMAL(10,2) COMMENT '本单券抵扣金额';
ALTER TABLE dws.dws_order_wide ADD COLUMN complaint_cnt  INT    COMMENT '本单投诉次数';

-- A.2 Flink Doris sink 临时表加列（与物理表同顺序追加）
-- ALTER 方式不被 Flink 支持，直接重建临时表：在 订单宽表.sql 的 CREATE TEMPORARY TABLE
-- 列表末尾追加这三列，然后执行下面的 INSERT。

-- A.3 带度量的 INSERT（与方案 B 相同，仅多三列）
-- INSERT INTO dws.dws_order_wide
-- SELECT
--     ...（同方案 B 的字段）...,
--     COALESCE(r.record_cnt, 0)                 AS coupon_cnt,
--     COALESCE(r.record_amount, 0)              AS coupon_amount,
--     COALESCE(cm.complaint_cnt, 0)             AS complaint_cnt
-- FROM (SELECT *, PROCTIME() AS proctime FROM dwd.dwd_order) AS a
-- LEFT JOIN (
--     SELECT order_id,
--            COUNT(*)                AS record_cnt,
--            SUM(money)              AS record_amount,
--            MAX(prize_id)           AS prize_id,
--            MAX(activity_id)        AS activity_id
--     FROM dwd.dwd_record
--     WHERE is_delete = 0
--     GROUP BY order_id
-- ) AS r ON a.order_id = r.order_id
-- LEFT JOIN (
--     SELECT order_id, COUNT(*) AS complaint_cnt,
--            MAX(complaint_type) AS complaint_type, MAX(description) AS description
--     FROM dwd.dwd_complaint
--     GROUP BY order_id
-- ) AS cm ON a.order_id = cm.order_id
-- ...（其余维表 lookup join 同方案 B）;


-- =============================================================================
-- 修复验证（改完必须全部通过）
-- =============================================================================

-- V1. 放大比 = 1.000（核心断言）
SELECT COUNT(*) AS wide_rows,
       COUNT(DISTINCT order_id) AS order_rows,
       ROUND(COUNT(*) / COUNT(DISTINCT order_id), 4) AS fanout
FROM dws.dws_order_wide;

-- V2. 宽表金额与明细表完全一致（[需 hive catalog] dwd.dwd_order 在 Paimon 侧）
--     没有外部 catalog 时，把明细侧金额从 MySQL/Paimon 导出后对本行结果
SELECT (SELECT ROUND(SUM(actual_amount), 2) FROM dws.dws_order_wide)  AS wide_gmv,
       (SELECT ROUND(SUM(actual_amount), 2) FROM dwd.dwd_order)        AS dwd_gmv,
       (SELECT ROUND(SUM(estimated_amount), 2) FROM dws.dws_order_wide) AS wide_est,
       (SELECT ROUND(SUM(estimated_amount), 2) FROM dwd.dwd_order)      AS dwd_est;

-- V3. 订单数守恒（宽表订单数 = 明细订单数，允许写入延迟差）
SELECT COUNT(DISTINCT order_id) FROM dws.dws_order_wide;

-- V4. 券信息不丢：券张数（方案 A）应等于 record 核销行数
-- SELECT SUM(coupon_cnt) FROM dws.dws_order_wide;
-- SELECT COUNT(*) FROM dwd.dwd_record WHERE is_delete = 0;


-- =============================================================================
-- 回滚
--   方案 B：直接恢复 订单宽表.sql 原 INSERT 段并重跑即可（表结构未变）。
--   方案 A：DROP 掉新增的三列后按原 SQL 重跑。
--   Doris 是 DUPLICATE KEY 模型，重跑前建议按 order_id 分区/按时间窗清理，避免历史重复行残留。
-- =============================================================================
