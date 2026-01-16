# Real-time Data Warehouse Infrastructure Setup (实时数仓基础设施搭建指南)

本项目详细记录了基于 4 节点虚拟机环境的 PB 级实时数仓基础设施搭建过程。项目采用 **Flink + Kafka + ClickHouse + HBase** 的主流架构，涵盖了从底层 VMware 网络配置到应用层组件部署的全链路实操指南。

---

## 目录 (Table of Contents)

1. [基础设施与节点规划](#1-基础设施与节点规划)
2. [网络配置与系统初始化](#2-网络配置与系统初始化)
3. [集群管理自动化脚本](#3-集群管理自动化脚本)
4. [基础环境部署 (JDK & Zookeeper)](#4-基础环境部署-jdk--zookeeper)
5. [存储层部署 (Hadoop HDFS)](#5-存储层部署-hadoop-hdfs)
6. [数据管道部署 (Kafka & Canal)](#6-数据管道部署-kafka--canal)
7. [计算与应用层部署 (Flink, ClickHouse, HBase)](#7-计算与应用层部署-flink-clickhouse-hbase)
8. [项目结构规范](#8-项目结构规范)

---

## 1. 基础设施与节点规划

### 1.1 硬件资源
*   **物理机**: 2台 (PC-A, PC-B)
*   **虚拟机**: 4台 (CentOS 7.9 / RockyLinux 8)
*   **配置**: 建议单节点 4 Core, 8GB+ RAM, 50GB+ Disk

### 1.2 节点角色分配表
我们采用混合部署模式以最大化利用资源。

| 节点名称 | IP 地址 (示例) | 所在物理机 | 角色定位 | 部署组件 (核心服务) | 宝塔面板用途 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Node1** | 192.168.1.101 | PC A | **Master** | NameNode, ResourceManager, Flink JM, ZK, Kafka, Canal, MySQL | DB管理、文件上传、监控 |
| **Node2** | 192.168.1.102 | PC A | **Worker** | DataNode, NodeManager, Flink TM, ZK, Kafka, HBase Master | 节点监控、日志查看 |
| **Node3** | 192.168.1.103 | PC B | **Worker** | DataNode, NodeManager, Flink TM, ZK, Kafka, ClickHouse | 节点监控 |
| **Node4** | 192.168.1.104 | PC B | **Worker** | DataNode, NodeManager, Flink TM, Redis, HBase Region, ClickHouse | 节点监控 |

---

## 2. 网络配置与系统初始化

### 2.1 VMware 网络设置 (Bridged Mode)
为了实现跨物理机的虚拟机互通，必须使用 **桥接模式**。
1.  **VMware 虚拟网络编辑器**: 将 `VMnet0` 设置为 `Bridged` (桥接)，并手动选择物理网卡。
2.  **虚拟机设置**: 网络适配器选择 `VMnet0`。

### 2.2 静态 IP 配置
在每台虚拟机中编辑 `/etc/sysconfig/network-scripts/ifcfg-ens33`：
```bash
BOOTPROTO="static"
ONBOOT="yes"
IPADDR="192.168.1.101" # 对应节点修改 (101-104)
GATEWAY="192.168.1.1"  # 路由器网关
DNS1="114.114.114.114"
```
重启网络: `systemctl restart network`

### 2.3 主机名与 Hosts 映射
在所有节点执行：
```bash
# 修改各自主机名
hostnamectl set-hostname node1 

# 修改 /etc/hosts (所有节点保持一致)
192.168.1.101 node1
192.168.1.102 node2
192.168.1.103 node3
192.168.1.104 node4
```

### 2.4 宝塔面板安装
用于简化环境安装和监控。在所有节点执行：
```bash
yum install -y wget && wget -O install.sh https://download.bt.cn/install/install_6.0.sh && sh install.sh ed8484bec
```

---

## 3. 集群管理自动化脚本

为了避免重复劳动，我们需要配置 SSH 免密并编写分发脚本。

### 3.1 SSH 免密互信
在 **Node01** 上生成密钥并分发给所有节点（包括自己）：
```bash
ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
ssh-copy-id node1
ssh-copy-id node2
ssh-copy-id node3
ssh-copy-id node4
```

### 3.2 编写 `xsync` (集群文件分发脚本)
路径: `/root/bin/xsync`
```bash
#!/bin/bash
if [ $# -lt 1 ]; then echo Not Enough Argument!; exit; fi
for host in node1 node2 node3 node4
do
  echo ====================  $host  ====================
  for file in $@
  do
    if [ -e $file ]; then
        pdir=$(cd -P $(dirname $file); pwd)
        fname=$(basename $file)
        ssh $host "mkdir -p $pdir"
        rsync -av $pdir/$fname $host:$pdir
    else
        echo $file does not exists!
    fi
  done
done
```

### 3.3 编写 `xcall` (集群命令执行脚本)
路径: `/root/bin/xcall`
```bash
#!/bin/bash
if [ $# -lt 1 ]; then echo "No Args Input..."; exit ; fi
for host in node1 node2 node3 node4
do
    echo "========== $host =========="
    ssh $host "$*"
done
```
**注意**: 记得 `chmod +x /root/bin/*` 并将 `/root/bin` 加入 `PATH`。

---

## 4. 基础环境部署 (JDK & Zookeeper)

### 4.1 JDK 1.8 安装
1.  解压 JDK 到 `/opt/module/jdk1.8`。
2.  配置 `/etc/profile.d/my_env.sh`:
    ```bash
    export JAVA_HOME=/opt/module/jdk1.8
    export PATH=$PATH:$JAVA_HOME/bin
    ```
3.  分发: `xsync /opt/module/jdk1.8` 和 `xsync /etc/profile.d/my_env.sh`。

### 4.2 Zookeeper 集群 (Node1, 2, 3)
1.  配置 `zoo.cfg`: `dataDir=/opt/module/zookeeper/zkData`。
2.  添加集群配置:
    ```ini
    server.1=node1:2888:3888
    server.2=node2:2888:3888
    server.3=node3:2888:3888
    ```
3.  创建 `myid` 文件: 在 zkData 目录下分别写入 1, 2, 3。
4.  编写群起脚本 `zk.sh` 并启动。

---

## 5. 存储层部署 (Hadoop HDFS)

部署在 Node1 (NN), Node2 (2NN), Node2-4 (DN)。

### 5.1 核心配置
*   **core-site.xml**: 配置 `fs.defaultFS=hdfs://node1:8020`。
*   **hdfs-site.xml**: 配置 `dfs.replication=3`，`dfs.namenode.secondary.http-address=node2:9868`。
*   **yarn-site.xml**: 配置 `yarn.resourcemanager.hostname=node1`。
*   **workers**: 配置 `node2`, `node3`, `node4`。

### 5.2 初始化与启动
1.  **格式化 NameNode** (仅第一次): `hdfs namenode -format` (在 Node1)。
2.  **启动**: `start-dfs.sh` 和 `start-yarn.sh`。
3.  **验证**: 访问 `http://node1:9870` (HDFS) 和 `http://node1:8088` (YARN)。

---

## 6. 数据管道部署 (Kafka & Canal)

### 6.1 Kafka 集群 (Node1, 2, 3)
1.  **server.properties**:
    *   `broker.id`: 分别设为 0, 1, 2。
    *   `log.dirs`: `/opt/module/kafka/datas`。
    *   `zookeeper.connect`: `node1:2181,node2:2181,node3:2181/kafka`。
2.  编写群起脚本 `kf.sh`。

### 6.2 MySQL & Canal (Node01)
1.  **MySQL**: 使用宝塔极速安装 MySQL 8.0。
    *   配置 `my.cnf`: `log-bin=mysql-bin`, `binlog_format=ROW`, `server-id=1`。
2.  **Canal**:
    *   `canal.properties`: `canal.serverMode = kafka`, 指定 kafka 地址。
    *   `instance.properties`: 指向 MySQL 地址，配置 `canal.mq.topic=ODS_BASE_DB`。
3.  **验证**: 在 MySQL 插入数据，在 Node02 运行 Kafka Console Consumer 应能收到 JSON 数据。

---

## 7. 计算与应用层部署 (Flink, ClickHouse, HBase)

### 7.1 Flink Standalone HA
1.  **flink-conf.yaml**:
    *   `jobmanager.rpc.address: node01`
    *   `high-availability: zookeeper`
2.  **Hadoop 依赖**: 将 `flink-shaded-hadoop-3-uber.jar` 放入 lib 目录，或配置 `HADOOP_CLASSPATH`。
3.  **启动**: `start-cluster.sh`，WebUI: `http://node1:8081`。

### 7.2 ClickHouse (Node3, 4)
1.  安装: `yum install clickhouse-server clickhouse-client`。
2.  配置: `config.xml` 中打开 `<listen_host>::</listen_host>` 允许远程连接。
3.  启动: `systemctl start clickhouse-server`。

### 7.3 HBase (Node2 Master)
1.  **hbase-env.sh**: `export HBASE_MANAGES_ZK=false`。
2.  **hbase-site.xml**: `hbase.rootdir=hdfs://node01:8020/hbase`。
3.  **Jar 包冲突处理**: 删除 `lib/client-facing-thirdparty/slf4j-log4j12-*.jar`。

### 7.4 Redis & Flume
*   **Redis**: 宝塔一键安装 (Node04)，开启远程访问。
*   **Flume**: 配置 Kafka Sink，采集日志文件至 `ODS_BASE_LOG`。

---
## 8. 项目结构规范
---
| 功能点 | 1. 数据源 (Node4/Node1) | 2. 数据分流 (Node1) | 3. 核心计算程序 (Node1) | 4. 存储/查询 |
| :--- | :--- | :--- | :--- | :--- |
| **基础支撑** | `MockLogGenerator` (Java) | `BaseDBApp` (Flink) | - | Kafka DWD / HBase |
| **1. 动态黑名单** | `MockLogGenerator` (生成 ad_log) | - | **`AdClickAnalysisApp`** | Redis (`blacklist`) |
| **2. 实时恶意告警** | 同上 | - | 同上 (包含在 App 逻辑中) | Redis / 前端展示 |
| **3. 城市/省份交易统计** | `MockLogGenerator` (生成 order_info) | `BaseDBApp` | **`CityStatsTopNApp`** | Redis (`city_stats`) |
| **4. 省份 Top3 城市** | 同上 | `BaseDBApp` | **`CityStatsTopNApp`** | Redis (`top3_province`) |
| **5. 用户行为分析** | `MockLogGenerator` (直接写 DB) | - | - (直接查 MySQL) | MySQL (`user_behavior_stats`) |
---
### 第一部分：Flink 集群 Jar 包分析与运行计划

#### 1. 类功能解析
你的 Jar 包（`realtime-dw-1.0-SNAPSHOT.jar`）中包含以下三个核心类，它们是实现六大功能的基石：

*   **`com.example.gmall.realtime.app.dwd.BaseDBApp` (分流器)**
    *   **作用**：消费 `ods_base_db` (Kafka)，根据表名进行分流。
        *   维度表（如 `base_province`） -> 写入 **HBase**。
        *   事实表（如 `order_info`, `order_detail`） -> 写入 **Kafka DWD 层** (`dwd_trade_order_info` 等)。
    *   **必要性**：**必须最先运行**，它是所有交易数据的基础。
*   **`com.example.gmall.realtime.app.dwd.AdClickAnalysisApp` (风控/黑名单)**
    *   **作用**：消费 `ods_base_db` (中的 `ad_log` 表)，统计用户点击频次。如果单日单广告点击超标，将用户写入 **Redis 黑名单**。
    *   **对应功能**：功能 1 (生成动态黑名单), 功能 2 (实时警告)。
*   **`com.example.gmall.realtime.app.dws.CityStatsTopNApp` (聚合统计)**
    *   **作用**：消费 `dwd_trade_order_info`，进行双重聚合：
        1.  **开窗聚合**：算出每个城市、每5分钟窗口的交易总额。
        2.  **TopN排序**：按省份分组，算出各省前三名城市。
    *   **对应功能**：功能 3 (城市/省份交易情况), 功能 4 (各省 Top3 城市)。

#### 2. 需要运行的类
为了正确实现所有功能，你需要在 Flink 集群（或 Node01 Local 模式）运行以下**三个任务**：

1.  `BaseDBApp` (分流)
2.  `AdClickAnalysisApp` (黑名单)
3.  `CityStatsTopNApp` (交易统计 & Top3)

> **引用说明**：Flink 作业可以通过 Application 模式或 Session 模式提交，用户 Jar 包中的类会被加载到 System Classpath 中执行 [1][2]。

---

### 第二部分：全链路数据流向检查步骤

请按照数据流动的顺序，逐步执行以下命令进行检查。

#### 步骤 1：检查数据源 (Mock -> MySQL)
确保模拟器正在运行，且数据已落库。
*   **节点**：Node4 (运行 Generator), Node01 (MySQL)
*   **指令**：
    ```sql
    -- 在 Node01 MySQL 中执行
    SELECT count(*) FROM gmall.order_info; -- 应该不断增加
    SELECT count(*) FROM gmall.ad_log;    -- 应该不断增加
    SELECT DISTINCT city_name FROM gmall.order_info; -- 必须有城市名
    ```

#### 步骤 2：检查接入层 (Canal -> Kafka ODS)
确保 Canal 把 MySQL 变动发到了 Kafka。
*   **节点**：Node01
*   **指令**：
    ```bash
    /opt/module/kafka/bin/kafka-console-consumer.sh --bootstrap-server node01:9092 --topic ods_base_db
    ```
*   **现象**：应该能看到包含 `table: order_info` 或 `table: ad_log` 的 JSON 数据刷屏。

#### 步骤 3：检查分流层 (Flink BaseDBApp -> Kafka DWD)
确保 BaseDBApp 把数据分发到了 DWD topic。
*   **节点**：Node01
*   **指令**：
    ```bash
    /opt/module/kafka/bin/kafka-console-consumer.sh --bootstrap-server node01:9092 --topic dwd_trade_order_info
    ```
*   **现象**：应该看到**清洗后**的 JSON（没有 `type`, `old` 等 Canal 字段，直接是业务数据 `{"id":..., "total_amount":...}`）。

#### 步骤 4：检查计算结果 (Flink Apps -> Redis)
确保计算任务把结果写进了 Redis。
*   **节点**：Node01
*   **指令**：
    ```bash
    redis-cli -h node01
    > KEYS *
    ```
*   **预期结果**：
    *   `blacklist` (Set 集合，存黑名单用户 ID)
    *   `city_stats:2026-01-04_12:00` (Hash，存城市统计)
    *   `top3_province:2026-01-04_12:00` (Hash，存 Top3 排名)

---

### 第三部分：数据来源归类

为了让你心里有底，这里明确哪些数据是 Flink 算的，哪些是后端补全的：

| 功能点 | 数据来源 | 处理逻辑 |
| :--- | :--- | :--- |
| **1. 动态黑名单** | **Flink 实时流入** | `AdClickAnalysisApp` 写入 Redis `blacklist`。 |
| **2. 恶意警告** | **Flink 实时流入** | 同上，前端读取 Redis 展示。 |
| **3. 交易统计(省/市)** | **Flink 实时流入** | `CityStatsTopNApp` 聚合写入 Redis `city_stats`。 |
| **4. 省份 Top3 城市** | **Flink 实时流入** | `CityStatsTopNApp` 排序写入 Redis `top3_province`。 |
| **5. 用户行为分析** | **后端查 MySQL** | 模拟器直接写入 MySQL `user_behavior_stats` 表，后端 SQL 查询。 |
| **6. 快递/状态/营收** | **后端查 MySQL** | 模拟器写入 MySQL `order_info`，后端 SQL `GROUP BY` 查询。 |
| *今日订单时段* | *后端查 MySQL* | 后端 SQL 按小时聚合。 |
| *月度走势* | *后端 Mock/查库* | 为了图表好看，后端可能进行了部分 Mock 或简化查询。 |

---
---
1.  确保数据库中有对应的表（可根据MockLogGenerator中的表生成，该代码作用是生成数据插入到对应的mysql数据库中）
2.  将仓库中的warehouse文件夹中的内容打包，发送到虚拟机上，使用flink集群运行BaseDBApp，AdClickAnalysisApp，CityStatsTopNApp三个类
3.  运行MockLogGenerator.java去观察数据是否成功的有数据流入
4.  开启前后端，观察页面是否有实时变化。
---
## 快速开始 (Quick Start)

1.  确认所有节点 `jps` 进程正常。
2.  在 Node1 运行 `zk.sh start` -> `kf.sh start` -> `start-dfs.sh` -> `start-yarn.sh`。
3.  启动 Canal 和 Flink Cluster。
4.  提交 Flink Job，观察 ClickHouse 数据落地情况。
