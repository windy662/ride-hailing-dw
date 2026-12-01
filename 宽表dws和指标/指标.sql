
--指标 1：冒发率
-- 全平台总的冒发率
select sum(case when status>=1 then 1.0 else 0.0 end)/sum(1.0) from 
dws.dws_order_wide ;

-- 全平台最近一个小时的冒发率
select year(start_time),month(start_time),day(start_time),hour(start_time),
sum(case when status>=1 then 1.0 else 0.0 end)/sum(1.0) 
from 
dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time),hour(start_time);

-- 全平台每天的冒发率
select year(start_time),month(start_time),day(start_time),
sum(case when status>=1 then 1.0 else 0.0 end)/sum(1.0) 
from 
dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time);


-- 每个城市每天冒发率
select city,year(start_time),month(start_time),day(start_time),
sum(case when status>=1 then 1.0 else 0.0 end)/sum(1.0) 
from 
dws.dws_order_wide
group by city,year(start_time),month(start_time),day(start_time);



--指标 2：呼叫率
-- 全平台总的呼叫率
select sum(case when status>=2 then 1.0 else 0.0 end) / sum(case when status>=1 then 1.0 else 0.0 end) from dws.dws_order_wide;

-- 全平台每天的呼叫率
select year(start_time),month(start_time),day(start_time),
sum(case when status>=2 then 1.0 else 0.0 end) / sum(case when status>=1 then 1.0 else 0.0 end)
from dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天呼叫率
select city,year(start_time),month(start_time),day(start_time),
sum(case when status>=2 then 1.0 else 0.0 end) / sum(case when status>=1 then 1.0 else 0.0 end)
from dws.dws_order_wide
group by city,year(start_time),month(start_time),day(start_time);


--指标 3：补贴率
-- 全平台总的补贴率 (注意防止分母为0)
select sum(estimated_amount - actual_amount) / nullif(sum(actual_amount), 0) from dws.dws_order_wide where actual_amount > 0;

-- 全平台每天的补贴率
select year(start_time),month(start_time),day(start_time),
sum(estimated_amount - actual_amount) / nullif(sum(actual_amount), 0)
from dws.dws_order_wide
where actual_amount > 0
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天补贴率
select city,year(start_time),month(start_time),day(start_time),
sum(estimated_amount - actual_amount) / nullif(sum(actual_amount), 0)
from dws.dws_order_wide
where actual_amount > 0
group by city,year(start_time),month(start_time),day(start_time);


--指标 4：ASP（预估平均流水）
-- 全平台总的 ASP
select avg(estimated_amount) from dws.dws_order_wide where status >= 1;

-- 全平台每天的 ASP
select year(start_time),month(start_time),day(start_time), avg(estimated_amount)
from dws.dws_order_wide
where status >= 1
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天 ASP
select city,year(start_time),month(start_time),day(start_time), avg(estimated_amount)
from dws.dws_order_wide
where status >= 1
group by city,year(start_time),month(start_time),day(start_time);


--指标 5：实际支付
-- 全平台总实际支付金额
select sum(actual_amount) from dws.dws_order_wide;

-- 全平台每天实际支付金额
select year(start_time),month(start_time),day(start_time), sum(actual_amount)
from dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天实际支付金额
select city,year(start_time),month(start_time),day(start_time), sum(actual_amount)
from dws.dws_order_wide
group by city,year(start_time),month(start_time),day(start_time);


--指标 6：司机接单率
-- 全平台总的司机接单率
select count(distinct case when driver_id is not null then driver_id end) / sum(case when status>=1 then 1.0 else 0.0 end) from dws.dws_order_wide;

-- 全平台每天的司机接单率
select year(start_time),month(start_time),day(start_time),
count(distinct case when driver_id is not null then driver_id end) / sum(case when status>=1 then 1.0 else 0.0 end)
from dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天司机接单率
select city,year(start_time),month(start_time),day(start_time),
count(distinct case when driver_id is not null then driver_id end) / sum(case when status>=1 then 1.0 else 0.0 end)
from dws.dws_order_wide
group by city,year(start_time),month(start_time),day(start_time);


--指标 7：乘客满意度
-- 全平台总满意度
select avg(rating) from dws.dws_order_wide where rating > 0;

-- 全平台每天满意度
select year(start_time),month(start_time),day(start_time), avg(rating)
from dws.dws_order_wide
where rating > 0
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天满意度
select city,year(start_time),month(start_time),day(start_time), avg(rating)
from dws.dws_order_wide
where rating > 0
group by city,year(start_time),month(start_time),day(start_time);

--指标 8：取消率（status=8 司机取消，status=9 乘客取消）
-- 全平台总取消率
select sum(case when status in (8, 9) then 1.0 else 0.0 end) / sum(1.0) from dws.dws_order_wide;

-- 全平台每天取消率
select year(start_time),month(start_time),day(start_time),
sum(case when status in (8, 9) then 1.0 else 0.0 end) / sum(1.0)
from dws.dws_order_wide
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天取消率
select city,year(start_time),month(start_time),day(start_time),
sum(case when status in (8, 9) then 1.0 else 0.0 end) / sum(1.0)
from dws.dws_order_wide
group by city,year(start_time),month(start_time),day(start_time);

--指标 9：平均乘坐时长（当前用 trip_time 近似，等待时间字段待补充）
-- 全平台总平均乘坐时长（trip_time = end_time - start_time）
select avg(trip_time) from dws.dws_order_wide where trip_time is not null;

-- 全平台每天平均乘坐时长
select year(start_time),month(start_time),day(start_time), avg(trip_time)
from dws.dws_order_wide
where trip_time is not null
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天平均乘坐时长
select city,year(start_time),month(start_time),day(start_time), avg(trip_time)
from dws.dws_order_wide
where trip_time is not null
group by city,year(start_time),month(start_time),day(start_time);

--指标 10：乘客活跃度
-- 全平台总乘客活跃度
select count(distinct passenger_id) from dws.dws_order_wide where status >= 1;

-- 全平台每天乘客活跃度
select year(start_time),month(start_time),day(start_time), count(distinct passenger_id)
from dws.dws_order_wide
where status >= 1
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天乘客活跃度
select city,year(start_time),month(start_time),day(start_time), count(distinct passenger_id)
from dws.dws_order_wide
where status >= 1
group by city,year(start_time),month(start_time),day(start_time);

--指标 11：司机活跃度
-- 全平台总司机活跃度
select count(distinct case when driver_id is not null then driver_id end) from dws.dws_order_wide where status >= 1;

-- 全平台每天司机活跃度
select year(start_time),month(start_time),day(start_time), count(distinct case when driver_id is not null then driver_id end)
from dws.dws_order_wide
where status >= 1
group by year(start_time),month(start_time),day(start_time);

-- 每个城市每天司机活跃度
select city,year(start_time),month(start_time),day(start_time), count(distinct case when driver_id is not null then driver_id end)
from dws.dws_order_wide
where status >= 1
group by city,year(start_time),month(start_time),day(start_time);

--指标 12 & 13：乘客/司机留存率（次日留存
-- 全平台每天的乘客次日留存率
select 
    a.dt_year, a.dt_month, a.dt_day,
    count(distinct b.passenger_id) / count(distinct a.passenger_id) as passenger_retention_rate
from 
    (select distinct passenger_id, year(start_time) as dt_year, month(start_time) as dt_month, day(start_time) as dt_day from dws.dws_order_wide where status>=1) a
left join 
    (select distinct passenger_id, year(start_time) as dt_year, month(start_time) as dt_month, day(start_time) as dt_day from dws.dws_order_wide where status>=1) b
on a.passenger_id = b.passenger_id 
   -- 找第二天也活跃的（这里简化处理，假设是连续自然日）
   and b.dt_year = a.dt_year and b.dt_month = a.dt_month and b.dt_day = a.dt_day + 1 
group by a.dt_year, a.dt_month, a.dt_day;

-- 全平台每天的司机次日留存率（仅需把 passenger_id 换成 driver_id，并过滤非空）
select 
    a.dt_year, a.dt_month, a.dt_day,
    count(distinct b.driver_id) / count(distinct a.driver_id) as driver_retention_rate
from 
    (select distinct driver_id, year(start_time) as dt_year, month(start_time) as dt_month, day(start_time) as dt_day from dws.dws_order_wide where driver_id is not null) a
left join 
    (select distinct driver_id, year(start_time) as dt_year, month(start_time) as dt_month, day(start_time) as dt_day from dws.dws_order_wide where driver_id is not null) b
on a.driver_id = b.driver_id 
   and b.dt_year = a.dt_year and b.dt_month = a.dt_month and b.dt_day = a.dt_day + 1 
group by a.dt_year, a.dt_month, a.dt_day;



