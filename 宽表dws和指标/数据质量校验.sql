-- =============================================================================
-- 数据质量校验 / 口径对账 SQL
-- 作用：把《文档/指标字典.md》《文档/踩坑记录.md》里的每条约定变成可执行断言
--
-- 引擎约定：
--   [Doris]      默认执行环境，只依赖 Doris 内的 dws.dws_order_wide
--   [hive catalog] 需要在 Doris 建一个指向 Paimon/Hive 的 catalog 才能读到 dwd/dim 明细，
--                  建法见附录 A；没有外部 catalog 时，这些段落改用 Flink/Hive 客户端执行
--   [Paimon]     在 Flink SQL / Hive 客户端执行
-- 用法：按节执行，每节都写了「期望结果」，可直接挂到调度做日常巡检
-- =============================================================================


-- =============================================================================
-- 0. 预处理：口径基准视图（后续所有校验都基于它，避免宽表重复行污染）
--    [Doris] 需要 Doris 1.2+（低版本去掉 OR REPLACE，先 DROP VIEW 再 CREATE）
--    没有建视图权限时，把 dws.v_order_dedup 替换成对应的子查询即可
-- =============================================================================
CREATE OR REPLACE VIEW dws.v_order_dedup AS
SELECT order_id, passenger_id, driver_id, city, start_time, end_time,
       status, estimated_amount, actual_amount, trip_time, rating,
       activity_name, activity_type, prize_name, prize_type
FROM (
    SELECT w.*,
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY start_time DESC) AS rn
    FROM dws.dws_order_wide w
) t
WHERE rn = 1;
-- 期望：视图行数 = count(distinct order_id)


-- =============================================================================
-- 1. 口径双算：接单率「状态快照」vs「流水核销」【对应 踩坑记录 K1】
--    [Doris] 1.1 只用宽表；1.2 需要 hive catalog；1.3 是纯 Doris 合版（推荐日常跑）
-- =============================================================================

-- 1.1 口径 A：状态快照（Doris，只依赖宽表）
SELECT '接单率-状态快照' AS metric,
       SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END) AS numerator,
       SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END) AS denominator,
       ROUND(SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
             / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0), 4) AS rate_a
FROM dws.v_order_dedup;

-- 1.2 口径 B：流水核销（[hive catalog] dwd.dwd_record 需可见）
SELECT '接单率-流水核销' AS metric,
       COUNT(DISTINCT r.order_id) AS numerator,
       SUM(CASE WHEN o.status >= 1 THEN 1.0 ELSE 0.0 END) AS denominator,
       ROUND(COUNT(DISTINCT r.order_id)
             / NULLIF(SUM(CASE WHEN o.status >= 1 THEN 1.0 ELSE 0.0 END), 0), 4) AS rate_b
FROM dws.v_order_dedup o
LEFT JOIN (
    SELECT DISTINCT order_id
    FROM dwd.dwd_record
    WHERE is_delete = 0 AND record_status = 2      -- 只算「已核销」券，见 K6
) r ON o.order_id = r.order_id;

-- 1.3 两口径相对差（[hive catalog]；日常巡检跑这条）
SELECT ROUND((rate_a - rate_b) / NULLIF(rate_a, 0) * 100, 2) AS diff_pct
FROM (
    SELECT
        SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
          / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0)       AS rate_a,
        COUNT(DISTINCT r.order_id)
          / NULLIF(SUM(CASE WHEN o.status >= 1 THEN 1.0 ELSE 0.0 END), 0)     AS rate_b
    FROM dws.v_order_dedup o
    LEFT JOIN (SELECT DISTINCT order_id FROM dwd.dwd_record
               WHERE is_delete = 0 AND record_status = 2) r
    ON o.order_id = r.order_id
) t;
-- 期望：|diff_pct| <= 1.00；本地首次实测约 8%（历史口径问题，见 K1）


-- =============================================================================
-- 2. 行放大检测：宽表是否被一对多 JOIN 撑大【对应 踩坑记录 K2 / K11】
--    [Doris] 期望 fanout = 1.000
-- =============================================================================
SELECT
    COUNT(*)                              AS wide_rows,
    COUNT(DISTINCT order_id)              AS distinct_orders,
    ROUND(COUNT(*) / COUNT(DISTINCT order_id), 3) AS fanout
FROM dws.dws_order_wide;

-- 放大最严重的 TOP20 订单（定位是哪张附表一对多）
SELECT order_id, COUNT(*) AS c
FROM dws.dws_order_wide
GROUP BY order_id
HAVING COUNT(*) > 1
ORDER BY c DESC
LIMIT 20;

-- 2.3 与明细层对账（[hive catalog]）：dwd_order 与 dws 的订单数应基本一致
SELECT
    (SELECT COUNT(DISTINCT order_id) FROM dwd.dwd_order)       AS dwd_orders,
    (SELECT COUNT(DISTINCT order_id) FROM dws.dws_order_wide)  AS dws_orders,
    ROUND(ABS((SELECT COUNT(DISTINCT order_id) FROM dwd.dwd_order)
              - (SELECT COUNT(DISTINCT order_id) FROM dws.dws_order_wide))
          / NULLIF((SELECT COUNT(DISTINCT order_id) FROM dwd.dwd_order), 0) * 100, 3) AS gap_pct;
-- 期望：gap_pct < 0.5（差值来自写入延迟，可接受）


-- =============================================================================
-- 3. 基础质量断言：空值 / 越界 / 时间倒挂 / 金额异常【对应 踩坑记录 K5、指标字典 §0.3】
--    [Doris] 一行一个检查项，bad_rows 应可解释
-- =============================================================================
SELECT 'status 为空'                    AS check_item, COUNT(*) AS bad_rows FROM dws.v_order_dedup WHERE status IS NULL
UNION ALL SELECT 'status 越界(不在0-9)',   COUNT(*) FROM dws.v_order_dedup WHERE status < 0 OR status > 9
UNION ALL SELECT 'order_id 为空',          COUNT(*) FROM dws.v_order_dedup WHERE order_id IS NULL
UNION ALL SELECT 'city 为空',              COUNT(*) FROM dws.v_order_dedup WHERE city IS NULL OR city = ''
UNION ALL SELECT 'end_time 早于 start_time', COUNT(*) FROM dws.v_order_dedup WHERE end_time < start_time
UNION ALL SELECT 'actual_amount 为负',     COUNT(*) FROM dws.v_order_dedup WHERE actual_amount < 0
UNION ALL SELECT 'actual_amount 为空',     COUNT(*) FROM dws.v_order_dedup WHERE actual_amount IS NULL
UNION ALL SELECT 'estimated_amount 为负',  COUNT(*) FROM dws.v_order_dedup WHERE estimated_amount < 0
UNION ALL SELECT '已接单但 driver_id 为空', COUNT(*) FROM dws.v_order_dedup WHERE status >= 2 AND driver_id IS NULL
UNION ALL SELECT 'rating=0 未评价订单',    COUNT(*) FROM dws.v_order_dedup WHERE rating = 0;
-- 期望：status 为空/越界 = 0；已接单但 driver_id 为空 = 0；其余允许存在但要有趋势监控


-- =============================================================================
-- 4. 券口径校验：宽表推导的补贴额 vs 券核销汇总额【对应 踩坑记录 K6】
--    两侧不在同一引擎，分两步做：
--      4.1 [Doris]            出日报：subsidy_from_order
--      4.2 [Paimon/Flink]     出日报：subsidy_from_record
--      4.3 [Doris]            两张结果表对账（差异应稳定且可解释）
-- =============================================================================

-- 4.1 [Doris] 宽表侧：每日券抵扣金额（estimated - actual）
INSERT INTO ads.check_subsidy_doris
SELECT DATE(start_time) AS dt,
       ROUND(SUM(estimated_amount - actual_amount), 2) AS subsidy_from_order,
       ROUND(SUM(actual_amount), 2)                    AS gmv_actual,
       COUNT(*)                                        AS order_cnt
FROM dws.v_order_dedup
WHERE actual_amount > 0
GROUP BY DATE(start_time);

-- 4.2 [Paimon/Flink] 券侧：每日核销券金额（先落 Doris 或 Paimon 结果表）
-- 说明：dwd.dwd_record 在 Paimon；把结果写成 Paimon 表后，用 hive catalog 在 Doris 里读，
--       或直接导出 CSV 灌进 ads.check_subsidy_record。
--
-- INSERT INTO ads.check_subsidy_record
-- SELECT CAST(o.start_time AS DATE) AS dt,
--        ROUND(SUM(rc.money), 2)    AS subsidy_from_record,
--        COUNT(*)                   AS record_cnt
-- FROM dwd.dwd_record rc
-- JOIN dwd.dwd_order  o ON o.order_id = rc.order_id
-- WHERE rc.is_delete = 0 AND rc.record_status = 2       -- 1=发放 2=核销
-- GROUP BY CAST(o.start_time AS DATE);

-- 4.3 [Doris] 对账
SELECT w.dt,
       w.subsidy_from_order,
       r.subsidy_from_record,
       ROUND((w.subsidy_from_order - r.subsidy_from_record)
             / NULLIF(w.subsidy_from_order, 0) * 100, 2) AS diff_pct
FROM ads.check_subsidy_doris w
LEFT JOIN ads.check_subsidy_record r ON w.dt = r.dt
ORDER BY w.dt DESC
LIMIT 30;
-- 期望：diff_pct 稳定在一个可解释区间（平台直补/改价会造成差异），波动超过 5 个点需排查


-- =============================================================================
-- 5. 实时 vs 离线双向对数（同一指标、两条链路、同一时间窗）
--    实时侧：Doris dws 宽表（Flink 实时写入）        → 5.1
--    离线侧：Paimon/Hive 明细复算（不走宽表）        → 5.2
--    对账  ：两侧各落一张结果表后比较               → 5.3
--    期望  ：|实时 - 离线| / 离线 <= 0.5%，超出需查 checkpoint 延迟 / 重复写入
-- =============================================================================

-- 5.1 [Doris] 实时侧：当日 6 个核心指标
INSERT INTO ads.rt_metric_1d
SELECT DATE(start_time) AS dt,
       ROUND(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END)
             / NULLIF(SUM(1.0), 0), 4)                                                  AS bubble_rate,
       ROUND(SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
             / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0), 4)          AS accept_rate,
       ROUND(SUM(CASE WHEN status IN (8, 9) THEN 1.0 ELSE 0.0 END)
             / NULLIF(SUM(1.0), 0), 4)                                                  AS cancel_rate,
       ROUND(SUM(CASE WHEN actual_amount > 0 THEN estimated_amount - actual_amount ELSE 0 END)
             / NULLIF(SUM(CASE WHEN actual_amount > 0 THEN actual_amount ELSE 0 END), 0), 4) AS subsidy_rate,
       ROUND(SUM(CASE WHEN status >= 1 THEN estimated_amount ELSE 0 END)
             / NULLIF(SUM(CASE WHEN status >= 1 THEN 1 ELSE 0 END), 0), 2)              AS asp,
       ROUND(SUM(actual_amount), 2)                                                     AS gmv_actual
FROM dws.v_order_dedup
WHERE start_time >= DATE_SUB(CURRENT_DATE(), 1) AND start_time < CURRENT_DATE()
GROUP BY DATE(start_time);

-- 5.2 [Paimon/Spark] 离线侧：同一时间窗、同一口径，从 dwd 明细重算（不经过宽表）
--     SELECT
--         to_date(start_time) AS dt,
--         round(sum(if(status >= 1, 1, 0)) / count(*), 4)                                  AS bubble_rate,
--         round(sum(if(status >= 2, 1, 0)) / sum(if(status >= 1, 1, 0)), 4)                AS accept_rate,
--         round(sum(if(status IN (8, 9), 1, 0)) / count(*), 4)                             AS cancel_rate,
--         round(sum(if(actual_amount > 0, estimated_amount - actual_amount, 0))
--               / nullif(sum(if(actual_amount > 0, actual_amount, 0)), 0), 4)              AS subsidy_rate,
--         round(avg(if(status >= 1, estimated_amount, null)), 2)                           AS asp,
--         round(sum(actual_amount), 2)                                                     AS gmv_actual
--     FROM dwd.dwd_order
--     WHERE start_time >= '2026-12-01' AND start_time < '2026-12-02'
--     GROUP BY to_date(start_time);

-- 5.3 [Doris] 对账：任一侧缺失或比例类偏差超 0.5% 都会被打出来
SELECT COALESCE(a.dt, b.dt) AS dt,
       a.bubble_rate AS rt_bubble,  b.bubble_rate AS off_bubble,
       a.accept_rate AS rt_accept,  b.accept_rate AS off_accept,
       a.cancel_rate AS rt_cancel,  b.cancel_rate AS off_cancel,
       a.subsidy_rate AS rt_subsidy, b.subsidy_rate AS off_subsidy,
       a.asp AS rt_asp,             b.asp AS off_asp,
       a.gmv_actual AS rt_gmv,      b.gmv_actual AS off_gmv
FROM ads.rt_metric_1d  a
FULL OUTER JOIN ads.off_metric_1d b ON a.dt = b.dt
WHERE a.dt IS NULL OR b.dt IS NULL
   OR ABS(a.bubble_rate  - b.bubble_rate)  > 0.005
   OR ABS(a.accept_rate  - b.accept_rate)  > 0.005
   OR ABS(a.cancel_rate  - b.cancel_rate)  > 0.005
   OR ABS(a.subsidy_rate - b.subsidy_rate) > 0.005
   OR ABS(a.gmv_actual   - b.gmv_actual) / NULLIF(b.gmv_actual, 0) > 0.005;
-- 期望：返回 0 行


-- =============================================================================
-- 6. 指标合理性哨兵：比例类必须在 [0,1]，均值类落在业务区间
--    [Doris] 期望 0 行；有行即数据或口径异常
-- =============================================================================
SELECT 'bubble_rate 越界' AS anomaly, city, dt, val FROM (
    SELECT city, DATE(start_time) AS dt,
           SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END) / NULLIF(SUM(1.0), 0) AS val
    FROM dws.v_order_dedup GROUP BY city, DATE(start_time)
) t WHERE val < 0 OR val > 1
UNION ALL
SELECT 'accept_rate 越界', city, dt, val FROM (
    SELECT city, DATE(start_time) AS dt,
           SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
           / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0) AS val
    FROM dws.v_order_dedup GROUP BY city, DATE(start_time)
) t WHERE val < 0 OR val > 1
UNION ALL
SELECT 'cancel_rate 越界', city, dt, val FROM (
    SELECT city, DATE(start_time) AS dt,
           SUM(CASE WHEN status IN (8, 9) THEN 1.0 ELSE 0.0 END) / NULLIF(SUM(1.0), 0) AS val
    FROM dws.v_order_dedup GROUP BY city, DATE(start_time)
) t WHERE val < 0 OR val > 1
UNION ALL
SELECT 'asp 为负或超上限', city, dt, val FROM (
    SELECT city, DATE(start_time) AS dt, AVG(estimated_amount) AS val
    FROM dws.v_order_dedup WHERE status >= 1 GROUP BY city, DATE(start_time)
) t WHERE val < 0 OR val > 5000;


-- =============================================================================
-- 附录 A：[hive catalog] 可选配置（只在需要跨层对账时建一次）
-- -----------------------------------------------------------------------------
-- CREATE CATALOG hive PROPERTIES (
--     'type'          = 'hive',
--     'hive.metastore.uris' = 'thrift://master:9083',
--     'fs.defaultFS'  = 'hdfs://master:9000'
-- );
-- 建好后 dwd.dwd_order / dwd.dwd_record / dim.dim_* 可在 Doris 中直接查询（只读，适合对账）。
-- 若 Doris 版本过低不支持 hive catalog，就把第 2.3 / 4.2 / 5.2 节放到 Flink SQL 或 Hive 客户端执行，
-- 结果导出成 Doris 表后再做 4.3 / 5.3 的对账。
--
-- 附录 B：结果表建表语句（对账用，按需建一次）
-- CREATE TABLE IF NOT EXISTS ads.check_subsidy_doris (
--     dt DATE, subsidy_from_order DECIMAL(18,2), gmv_actual DECIMAL(18,2), order_cnt BIGINT
-- ) ENGINE=OLAP DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1;
-- CREATE TABLE IF NOT EXISTS ads.check_subsidy_record (
--     dt DATE, subsidy_from_record DECIMAL(18,2), record_cnt BIGINT
-- ) ENGINE=OLAP DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1;
-- CREATE TABLE IF NOT EXISTS ads.rt_metric_1d (
--     dt DATE, bubble_rate DECIMAL(10,4), accept_rate DECIMAL(10,4), cancel_rate DECIMAL(10,4),
--     subsidy_rate DECIMAL(10,4), asp DECIMAL(12,2), gmv_actual DECIMAL(16,2)
-- ) ENGINE=OLAP DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1;
-- CREATE TABLE IF NOT EXISTS ads.off_metric_1d (
--     dt DATE, bubble_rate DECIMAL(10,4), accept_rate DECIMAL(10,4), cancel_rate DECIMAL(10,4),
--     subsidy_rate DECIMAL(10,4), asp DECIMAL(12,2), gmv_actual DECIMAL(16,2)
-- ) ENGINE=OLAP DUPLICATE KEY(dt) DISTRIBUTED BY HASH(dt) BUCKETS 1;
-- =============================================================================
