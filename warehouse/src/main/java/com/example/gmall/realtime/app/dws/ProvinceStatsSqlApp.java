package com.example.gmall.realtime.app.dws;

import com.example.gmall.realtime.bean.ProvinceStats;
import com.example.gmall.realtime.utils.ClickHouseUtil;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

// 地区主题统计 SQL App (修复版：SQL处理 -> DataStream写入)
public class ProvinceStatsSqlApp {
    public static void main(String[] args) throws Exception {
        // 1. 获取执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 生产环境请调整
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        // 2. 使用 DDL 创建 Kafka 源表
        // 假设数据来自 dwd_trade_order_detail (确保该Topic存在且有数据)
        String sourceDDL = "CREATE TABLE dwd_trade_order_detail (" +
                "    id STRING," +
                "    order_id STRING," +
                "    province_id STRING," +
                "    total_amount DOUBLE," +
                "    split_total_amount DOUBLE," +
                "    ts BIGINT," +
                "    row_time AS TO_TIMESTAMP(FROM_UNIXTIME(ts / 1000))," +
                "    WATERMARK FOR row_time AS row_time - INTERVAL '5' SECOND" +
                ") WITH (" +
                "    'connector' = 'kafka'," +
                "    'topic' = 'dwd_trade_order_detail'," +
                "    'properties.bootstrap.servers' = 'node1:9092,node2:9092,node3:9092'," +
                "    'properties.group.id' = 'province_stats_group'," +
                "    'scan.startup.mode' = 'latest-offset'," +
                "    'format' = 'json'" +
                ")";
        tableEnv.executeSql(sourceDDL);

        // 3. 执行 SQL 查询：开窗聚合
        // 统计每 10 秒钟，各个省份的订单总金额
        Table resultTable = tableEnv.sqlQuery(
                "SELECT " +
                        "    DATE_FORMAT(TUMBLE_START(row_time, INTERVAL '10' SECOND), 'yyyy-MM-dd HH:mm:ss') as stt, " +
                        "    DATE_FORMAT(TUMBLE_END(row_time, INTERVAL '10' SECOND), 'yyyy-MM-dd HH:mm:ss') as edt, " +
                        "    province_id, " +
                        "    SUM(split_total_amount) as order_amount, " +
                        "    UNIX_TIMESTAMP() * 1000 as ts " +
                        "FROM dwd_trade_order_detail " +
                        "GROUP BY province_id, TUMBLE(row_time, INTERVAL '10' SECOND)"
        );

        // 4. 将 SQL 结果表转换为 DataStream
        DataStream<ProvinceStats> provinceStatsDS = tableEnv.toAppendStream(resultTable, ProvinceStats.class);

        // 5. 打印测试（可选）
        provinceStatsDS.print("ProvinceStats:");

        // 6. 写入 ClickHouse (使用自定义工具类)
        // 对应的 ClickHouse 建表语句见下方
        String sql = "INSERT INTO province_stats_2025 values(?,?,?,?,?)";
        provinceStatsDS.addSink(ClickHouseUtil.getJdbcSink(sql));

        env.execute("ProvinceStatsSqlApp");
    }
}