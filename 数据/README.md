# 数据说明

仓库不包含原始数据文件 `trip.sql`（约 79.6 MB，MySQL dump），避免 Git 仓库体积过大。

原始数据已发布到 GitHub Releases：

- Release 页面：https://github.com/windy662/ride-hailing-dw/releases/tag/v1.0.0
- 直接下载：https://github.com/windy662/ride-hailing-dw/releases/download/v1.0.0/trip.sql
- SHA256：`0e6834715cc0ceefd0aefd34822984c066e563c6adb9574a1c8fb166ab7a86aa`
- 文件大小：83,488,870 字节（约 79.6 MB）
- 校验文件：https://github.com/windy662/ride-hailing-dw/releases/download/v1.0.0/trip.sql.sha256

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



