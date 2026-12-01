# 数据说明

仓库不包含原始数据文件 `trip.sql`（约 79.6 MB，MySQL dump），避免 Git 仓库体积过大。

## 本地导入

1. 将 `trip.sql` 放到本目录下（`数据/trip.sql`）；
2. 登录 MySQL：

```bash
mysql -uroot -p
```

3. 创建数据库并导入：

```sql
CREATE DATABASE IF NOT EXISTS trip DEFAULT CHARACTER SET utf8mb4;
USE trip;
SOURCE 数据/trip.sql;
```

## 表清单

| 表名 | 说明 |
|---|---|
| `activity` | 营销活动 |
| `complaint` | 投诉 |
| `driver` | 司机 |
| `order` | 订单 |
| `passenger` | 乘客 |
| `prize` | 奖品 |
| `record` | 流水记录 |
| `review` | 评价 |

## 注意

- `trip.sql` 已加入 `.gitignore`，不要提交到 GitHub；
- 如果需要共享数据，建议放到网盘、对象存储或 GitHub Releases，并在 README 中提供下载方式；
- 数据仅用于学习和演示，使用前请确认脱敏和授权情况。
