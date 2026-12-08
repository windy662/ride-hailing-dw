-- =============================================================================
-- 数据倾斜治理（检测 + 广播 + 加盐两阶段聚合）
-- 对应《文档/踩坑记录.md》K9
-- 引擎：默认 Doris；标注 [Flink SQL] / [Spark SQL] / [Hive] 的片段在对应引擎执行
-- 依赖：口径基准视图 dws.v_order_dedup，定义见 数据质量校验.sql 第 0 节；
--       2.1 的 dim.dim_passenger 需要 Doris 建了 hive catalog（见 数据质量校验.sql 附录 A），
--       只做检测（第 1、3 节）时不需要外部 catalog。
-- 约定：本文件里被 "--" 注释掉的是示例/可选片段，不会被误执行；
--       含 hint 的 SQL 一律用行注释，避免 /*+ ... */ 提前闭合块注释
-- =============================================================================

-- =============================================================================
-- 1. 倾斜检测：先量化，再优化（不要凭感觉加盐）
-- =============================================================================

-- 1.1 维度分布：max/avg 比值 > 3 即可判定倾斜
SELECT
    'city' AS dim,
    COUNT(DISTINCT city) AS key_cnt,
    MAX(c) AS max_rows,
    ROUND(AVG(c), 1) AS avg_rows,
    ROUND(MAX(c) / NULLIF(AVG(c), 0), 2) AS skew_ratio
FROM (SELECT city, COUNT(*) AS c FROM dws.dws_order_wide GROUP BY city) t;

-- 1.2 热点 key TOP10 及占比（TOP1 占比 > 30% 时要优先处理）
SELECT city, COUNT(*) AS c,
       ROUND(COUNT(*) / SUM(COUNT(*)) OVER () * 100, 2) AS pct
FROM dws.dws_order_wide
GROUP BY city
ORDER BY c DESC
LIMIT 10;

-- 1.3 日分区倾斜（某些日期数据量暴涨时优先按日期裁剪）
SELECT DATE(start_time) AS dt, COUNT(*) AS c
FROM dws.dws_order_wide
GROUP BY DATE(start_time)
ORDER BY c DESC
LIMIT 30;


-- =============================================================================
-- 2. 广播小维表：4 张 DIM 都是小表（万级以内），join 时广播能省掉大部分 shuffle
--    判断标准：维表 < 100MB 且 join 后不放大
-- =============================================================================

-- 2.1 Doris：开启广播 join + 显式 hint（两种写法任选其一）
SET enable_broadcast_join = 1;

-- 维度表都是小表（万级），广播后不产生 shuffle
SELECT /*+ BROADCAST(p) */
    w.city, COUNT(*) AS order_cnt, COUNT(DISTINCT w.passenger_id) AS passenger_cnt
FROM dws.dws_order_wide w
LEFT JOIN dim.dim_passenger p ON w.passenger_id = p.passenger_id
GROUP BY w.city;

-- 2.2 [Flink SQL] 宽表构建时 4 张 DIM 全部走广播/lookup join（示例，按需启用）
--     注意：Flink 的 lookup join 本身是点查，不需要广播 hint；
--           只有"维表当普通流表做 regular join"时才需要 BROADCAST。
--     示例：
--     INSERT INTO dws.dws_order_wide
--     SELECT /*+ BROADCAST(g, h) */
--         a.order_id, a.passenger_id, ..., e.name AS passenger_name, f.name AS driver_name
--     FROM (SELECT *, PROCTIME() AS proctime FROM dwd.dwd_order) a
--     LEFT JOIN dwd.dwd_review    c  ON a.order_id = c.order_id
--     LEFT JOIN dwd.dwd_complaint cm ON a.order_id = cm.order_id
--     LEFT JOIN dim.dim_passenger e  FOR SYSTEM_TIME AS OF a.proctime ON a.passenger_id = e.passenger_id
--     LEFT JOIN dim.dim_driver    f  FOR SYSTEM_TIME AS OF a.proctime ON a.driver_id    = f.driver_id
--     LEFT JOIN dim.dim_prize     g  FOR SYSTEM_TIME AS OF a.proctime ON b.prize_id     = g.prize_id
--     LEFT JOIN dim.dim_activity  h  FOR SYSTEM_TIME AS OF a.proctime ON b.activity_id  = h.activity_id;
--     完整可执行版本见 宽表dws和指标/订单宽表.sql L104-L157


-- =============================================================================
-- 3. 加盐两阶段聚合：把热点 key 拆成 N 份，第二阶段再合并
--    适用：group by city / group by activity 时单个 key 数据量过大
--    代价：多一次 hash + 一次小结果集聚合；N 建议 4~16（与热点占比同量级）
-- =============================================================================

-- 3.1 常规写法（基线：热点 key 会跑到同一个 task）
WITH dedup AS (
    SELECT city, status, estimated_amount, actual_amount
    FROM dws.v_order_dedup
)
SELECT city,
       ROUND(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END) / NULLIF(SUM(1.0), 0), 4) AS bubble_rate,
       ROUND(SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)
             / NULLIF(SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END), 0), 4)          AS accept_rate,
       ROUND(SUM(CASE WHEN status IN (8, 9) THEN 1.0 ELSE 0.0 END) / NULLIF(SUM(1.0), 0), 4) AS cancel_rate,
       ROUND(SUM(estimated_amount - actual_amount) / NULLIF(SUM(actual_amount), 0), 4)  AS subsidy_rate,
       ROUND(SUM(CASE WHEN status >= 1 THEN estimated_amount ELSE 0 END)
             / NULLIF(SUM(CASE WHEN status >= 1 THEN 1 ELSE 0 END), 0), 2)               AS asp,
       ROUND(SUM(actual_amount), 2)                                                     AS gmv_actual
FROM dedup
GROUP BY city;

-- 3.2 加盐两阶段写法（结果与 3.1 一致，热点被打散到 N 个 task）
WITH dedup AS (
    SELECT city, status, estimated_amount, actual_amount
    FROM dws.v_order_dedup
),
salted AS (
    -- 第一阶段：每条明细挂一个随机盐，热点 key 被拆成 N 份
    SELECT city,
           CONCAT(city, '#', CAST(CAST(RAND() * 8 AS INT) AS STRING)) AS salt_key,
           status, estimated_amount, actual_amount
    FROM dedup
),
stage1 AS (
    -- 第一阶段：按 (city, salt_key) 局部汇总，输出全部是可累加的度量
    SELECT city, salt_key,
           SUM(CASE WHEN status >= 1 THEN 1.0 ELSE 0.0 END)             AS cnt_call,
           SUM(CASE WHEN status >= 2 THEN 1.0 ELSE 0.0 END)             AS cnt_accept,
           SUM(CASE WHEN status IN (8, 9) THEN 1.0 ELSE 0.0 END)        AS cnt_cancel,
           SUM(1.0)                                                    AS cnt_all,
           SUM(estimated_amount - actual_amount)                       AS subsidy_amt,
           SUM(actual_amount)                                          AS gmv,
           SUM(CASE WHEN status >= 1 THEN estimated_amount ELSE 0 END)  AS est_amt,
           SUM(CASE WHEN status >= 1 THEN 1 ELSE 0 END)                 AS est_cnt
    FROM salted
    GROUP BY city, salt_key
)
-- 第二阶段：按 city 合并 N 份局部结果（数据量已缩小 2~3 个数量级）
SELECT city,
       ROUND(SUM(cnt_call)    / NULLIF(SUM(cnt_all), 0), 4)   AS bubble_rate,
       ROUND(SUM(cnt_accept)  / NULLIF(SUM(cnt_call), 0), 4)  AS accept_rate,
       ROUND(SUM(cnt_cancel)  / NULLIF(SUM(cnt_all), 0), 4)   AS cancel_rate,
       ROUND(SUM(subsidy_amt) / NULLIF(SUM(gmv), 0), 4)       AS subsidy_rate,
       ROUND(SUM(est_amt)     / NULLIF(SUM(est_cnt), 0), 2)   AS asp,
       ROUND(SUM(gmv), 2)                                     AS gmv_actual
FROM stage1
GROUP BY city;
-- 判定：3.2 与 3.1 结果完全一致（浮点末位允许差异），且最长 task 耗时明显下降


-- =============================================================================
-- 4. 大表 join 大表：一侧加盐 + 另一侧扩容（map-side 复制）
--    场景：订单宽表 join 活动表时，某个 activity 命中几百万行
-- =============================================================================

-- 4.1 Doris 写法：事实侧加盐，维侧按 N 复制
WITH fact AS (
    SELECT city, activity_name, status, actual_amount
    FROM dws.v_order_dedup
    WHERE activity_name IS NOT NULL
),
dim_expanded AS (
    SELECT d.activity_name, n.salt
    FROM (SELECT DISTINCT activity_name FROM fact) d
    CROSS JOIN (SELECT 0 AS salt UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
                UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7) n
),
fact_salted AS (
    SELECT city, activity_name,
           CAST(CAST(RAND() * 8 AS INT) AS INT) AS salt,
           status, actual_amount
    FROM fact
)
SELECT f.activity_name,
       COUNT(*) AS order_cnt,
       ROUND(SUM(f.actual_amount), 2) AS gmv
FROM fact_salted f
JOIN dim_expanded d
  ON f.activity_name = d.activity_name
 AND f.salt          = d.salt
GROUP BY f.activity_name;

-- 4.2 [Hive] 等价写法：LATERAL VIEW EXPLODE 生成盐列
--     SELECT d.activity_name, t.salt
--     FROM (SELECT DISTINCT activity_name FROM dws.v_order_dedup) d
--     LATERAL VIEW EXPLODE(ARRAY(0,1,2,3,4,5,6,7)) t AS salt;


-- =============================================================================
-- 5. [Spark SQL] 离线复算侧的同一套治理（大表关联改 Spark 跑）
--    说明：Spark AQE 能自动处理大部分倾斜，优先开 AQE，兜底再上 hint
-- =============================================================================
-- SET spark.sql.adaptive.enabled = true;
-- SET spark.sql.adaptive.skewJoin.enabled = true;
-- SET spark.sql.adaptive.skewJoin.skewedPartitionFactor = 5;
-- SET spark.sql.adaptive.advisoryPartitionSizeInBytes = 128m;
--
-- -- 5.1 AQE 处理不了时，显式 skew hint（hint 内不要出现块注释符）
-- SELECT /*+ SKEW('f', 'city', '北京') */ f.city, COUNT(*) AS order_cnt
-- FROM dwd.dwd_order f
-- GROUP BY f.city;
--
-- -- 5.2 小维表广播
-- SELECT /*+ BROADCAST(d) */ f.order_id, d.name
-- FROM dwd.dwd_order f
-- LEFT JOIN dim.dim_driver d ON f.driver_id = d.driver_id;


-- =============================================================================
-- 6. 优化前后验证清单（改造完必须回填这四行数据）
-- -----------------------------------------------------------------------------
-- | 场景                  | 改造前最长 task | 改造后最长 task | 分区 max/avg |
-- |-----------------------|-----------------|-----------------|--------------|
-- | group by city         |                 |                 |              |
-- | 宽表 join 4 张 DIM     |                 |                 |              |
-- | 大表 join 活动表        |                 |                 |              |
-- 判定标准：最长/平均 task 耗时 < 2；分区 max/avg 行数 < 3；结果与基线完全一致
-- =============================================================================
