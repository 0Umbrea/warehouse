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

## 快速开始 (Quick Start)

1.  确认所有节点 `jps` 进程正常。
2.  在 Node1 运行 `zk.sh start` -> `kf.sh start` -> `start-dfs.sh` -> `start-yarn.sh`。
3.  启动 Canal 和 Flink Cluster。
4.  提交 Flink Job，观察 ClickHouse 数据落地情况。
