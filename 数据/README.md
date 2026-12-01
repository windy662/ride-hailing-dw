# 数据说明

仓库不包含原始数据文件 `trip.sql`（约 73.7 MB，MySQL 脱敏 dump），避免 Git 仓库体积过大。

发布到 Release 的 `trip.sql` 已脱敏：

- 乘客/司机姓名 → `乘客xxxxx` / `司机xxx`
- 手机号 → `000xxxxxxxx`
- 邮箱 → `passenger<id>@example.invalid` / `driver<id>@example.invalid`
- 地址、起终点 → `已脱敏地址` / `起点已脱敏` / `终点已脱敏`
- 驾照号 → `LICxxxxxx`
- 投诉描述、评价内容 → 固定脱敏占位文本
- 活动/奖品的员工昵称、创建者/修改者 ID → `员工xxx` / `creator-xxx` / `updater-xxx`

脱敏数据已发布到 GitHub Releases：

- Release 页面：https://github.com/windy662/ride-hailing-dw/releases/tag/v1.0.0
- 直接下载：https://github.com/windy662/ride-hailing-dw/releases/download/v1.0.0/trip.sql
- SHA256：`a9293d8f08362a3b15bb25c2f247591ed341cd46c1d84cb02e8e21bd00bfed2f`
- 文件大小：77,265,734 字节（约 73.7 MB）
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



