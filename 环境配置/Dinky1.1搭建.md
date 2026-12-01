# Dinky1.1搭建

## 1、上传解压配置环境变量

```shell
export DINKY_HOME=/usr/local/soft/dinky-1.1.0
export PATH=$PATH:$DINKY_HOME/bin
```

## 2、配置数据库

```shell
# 修改数据库配置,将master改成localhost
cd /usr/local/soft/dinky-1.1.0/config
vim application-mysql.yml

#登录mysql
mysql -uroot -p
#创建数据库
create database dinky;
use dinky;
source sql/dinky-mysql.sql
```

## 3、修改配置文件

```shell
config/application.yml
config/application-mysql.yml
```

## 4、启动

```shell
sh auto.sh start
#停止
sh auto.sh stop
#重启
sh auto.sh restart
#查看状态
sh auto.sh status

http://master:8888 
默认用户名/密码: admin/dinky123!@#（首次登录后请立即修改）
```

