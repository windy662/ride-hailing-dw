# Paimon

https://paimon.apache.org/docs/1.4/flink/sql-query/

## 1、整合flink

```shell
paimon-flink-1.18-1.1-20250125.002517-35.jar
# 将jar包上传到flink的lib目录下
# 重启flink集群
```

## 2、使用

### 1、flink Catalog

> 使用flink catalog的方式，只能在flink中使用
>
> catalog---Database---table---行---列---单元格

- 创建catalog

```sql
-- 创建paimon catalog
-- 实际上创建的是基于paimon的catalog
CREATE CATALOG paimon_catalog WITH (
    'type'='paimon',
    'warehouse'='hdfs://master:9000/data/paimon'
);
-- 切换catalog
USE CATALOG paimon_catalog;

-- 创建表
CREATE TABLE word_count (
    word STRING PRIMARY KEY NOT ENFORCED,
    cnt BIGINT
);

-- 表保存的位置
hdfs dfs -ls /data/paimon
```

- 写入数据

```sql
-- 创建临时表，用于生成数据
CREATE TEMPORARY TABLE word_table (
    word STRING
) WITH (
    'connector' = 'datagen',
    'fields.word.length' = '1',
    'rows-per-second'='10'
);

-- 设置checkpoint的间隔时间
SET 'execution.checkpointing.interval' = '10 s';

-- 实时写入数据到paimon的表中
INSERT INTO word_count 
SELECT word, COUNT(*) 
FROM word_table GROUP BY word;
```

- 查看结果

```sql
hdfs dfs -ls hdfs://master:9000/data/paimon/default.db/word_count/

-- 在flink中查询结果
select * from word_count;
```

- 批处理模式查询

```sql
-- use tableau result mode
SET 'sql-client.execution.result-mode' = 'tableau';

-- switch to batch mode
RESET 'execution.checkpointing.interval';
SET 'execution.runtime-mode' = 'batch';

-- olap query the table
SELECT * FROM word_count;
```

- 流出模式查询

```sql
-- switch to streaming mode
SET 'execution.runtime-mode' = 'streaming';

SELECT * FROM word_count;
```

### 2、Generic-Catalog

> 可以在hive和spark或者其他的框架中查询paimon的数据

- 创建catalog

```sql
CREATE CATALOG generic_catalog WITH (
    'type'='paimon-generic',
    'hive-conf-dir'='/usr/local/soft/hive-3.1.3/conf',
    'hadoop-conf-dir'='/usr/local/soft/hadoop-3.1.3/etc/hadoop'
);

USE CATALOG generic_catalog;

--  创建paimon表
CREATE TABLE word_count (
    word STRING PRIMARY KEY NOT ENFORCED,
    cnt BIGINT
) WITH (
    'connector'='paimon'
);
```

- 写入数据

```sql
CREATE TEMPORARY TABLE word_table (
    word STRING
) WITH (
    'connector' = 'datagen',
    'fields.word.length' = '1',
     'rows-per-second'='10'
);

SET 'execution.checkpointing.interval' = '10 s';

INSERT INTO word_count SELECT word, COUNT(*) FROM word_table GROUP BY word;
```

- 查看结果

```sql
hdfs dfs -ls /user/hive/warehouse/word_count
```

- 批处理模式查询

```sql
-- use tableau result mode
SET 'sql-client.execution.result-mode' = 'tableau';

-- switch to batch mode
RESET 'execution.checkpointing.interval';
SET 'execution.runtime-mode' = 'batch';

-- olap query the table
SELECT * FROM word_count;
```

- 流出模式查询

```sql
-- switch to streaming mode
SET 'execution.runtime-mode' = 'streaming';

SELECT * FROM word_count;
```

- 在hive中查询表

  > 只能使用批处理模式查询

```sql
SELECT * FROM word_count;
```

## 3、完整实时案例

### 1、使用flink cdc实时采集数据库数据

```sql
CREATE CATALOG generic_catalog WITH (
    'type'='paimon-generic',
    'hive-conf-dir'='/usr/local/soft/hive-3.1.3/conf',
    'hadoop-conf-dir'='/usr/local/soft/hadoop-3.1.3/etc/hadoop'
);

USE CATALOG generic_catalog;

-- 创建cdc表
CREATE TABLE ods.ods_szt_data_cdc (
    id String comment '主键', -- 手动在mysql中增加一个自增的主键
    car_no String comment '车牌号',
    card_no String comment '卡号',
    close_date String comment '结算日期',
    company_name String comment '公司名称',
    conn_mark int comment '联程标记',
    deal_date String comment '交易日期时间',
    deal_money DECIMAL(10,2) comment '交易金额',
    deal_type String comment '交易类型',
    deal_value DECIMAL(10,2) comment '交易值',
    equ_no String comment '设备编码',
    station String comment '线路站点',
    PRIMARY KEY(id) NOT ENFORCED
) WITH (
     'connector' = 'mysql-cdc',
     'hostname' = 'master',
     'port' = '3306',
     'username' = 'root',
     'password' = 'YOUR_PASSWORD',
     'database-name' = 'szt',
     'table-name' = 'szt_data'
);

-- 创建paimon表
CREATE TABLE ods.ods_szt_data_paimon (
    id String comment '主键',
    car_no String comment '车牌号',
    card_no String comment '卡号',
    close_date String comment '结算日期',
    company_name String comment '公司名称',
    conn_mark int comment '联程标记',
    deal_date String comment '交易日期时间',
    deal_money DECIMAL(10,2) comment '交易金额',
    deal_type String comment '交易类型',
    deal_value DECIMAL(10,2) comment '交易值',
    equ_no String comment '设备编码',
    station String comment '线路站点',
    PRIMARY KEY(id) NOT ENFORCED
) WITH (
   'connector'='paimon'
);

-- 将数据实时写入paimon的表
insert into ods.ods_szt_data_paimon
select * from ods.ods_szt_data_cdc ;
```

### 3、基于paimon的表进行指标计算（离线/实时）

```sql
create table  dwd.dwd_fact_szt_in_out_detail_paimon(
    id String comment '主键',
    car_no String comment '车牌号',
    card_no String comment '卡号',
    close_date String comment '结算日期',
    company_name String comment '公司名称',
    conn_mark int comment '联程标记',
    deal_date String comment '交易日期时间',
    deal_money DECIMAL(10,2) comment '交易金额',
    deal_value DECIMAL(10,2) comment '交易值',
    equ_no String comment '设备编码',
    station String comment '线路站点',
    deal_type String comment '交易类型',
    PRIMARY KEY(id) NOT ENFORCED
)WITH (
   'connector'='paimon'
);

insert into  dwd.dwd_fact_szt_in_out_detail_paimon
select
id,
car_no,
card_no,
close_date,
company_name,
conn_mark,
deal_date,
deal_money,
deal_value,
equ_no,
station,
case when deal_type = '地铁入站' then 'I' else 'O' end as deal_type
from
ods.ods_szt_data_paimon
where deal_type <> '巴士'
and date_format(deal_date,'HH:mm') > '06:14'
and date_format(deal_date,'HH:mm') < '23:59';
```

