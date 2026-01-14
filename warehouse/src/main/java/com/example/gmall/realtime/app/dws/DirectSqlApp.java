package com.example.gmall.realtime.app.dws;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class DirectSqlApp {
    public static void main(String[] args) throws Exception {
        // 1. 设置流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 生产环境务必开启 Checkpoint
        // env.enableCheckpointing(5000L);

        EnvironmentSettings settings = EnvironmentSettings.newInstance().useBlinkPlanner().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // 2. 定义 Source 表 (已确认你修复了 value.type 问题)
        tableEnv.executeSql(
                "CREATE TABLE kafka_ods_source (" +
                        "  id BIGINT, " +
                        "  province_id INT, " +
                        "  final_total_amount DECIMAL(16, 2), " +
                        "  create_time STRING, " +
                        "  origin_table STRING METADATA FROM 'value.table' VIRTUAL, " +
                        "  rt AS TO_TIMESTAMP(create_time), " +
                        "  WATERMARK FOR rt AS rt - INTERVAL '2' SECOND " +
                        ") WITH (" +
                        "  'connector' = 'kafka', " +
                        "  'topic' = 'ODS_BASE_DB', " +
                        "  'properties.bootstrap.servers' = 'node1:9092,node2:9092,node3:9092', " +
                        "  'properties.group.id' = 'direct_sql_group_final_v2', " +
                        "  'scan.startup.mode' = 'earliest-offset', " +
                        "  'format' = 'canal-json', " +
                        "  'canal-json.ignore-parse-errors' = 'true' " +
                        ")"
        );

        // 3. 定义 Sink 表 (ClickHouse)
        // 修复点：将 'connector'='jdbc' 改为 'clickhouse'
        // 注意：这要求你的环境中有 flink-connector-clickhouse 的依赖
        tableEnv.executeSql(
                "CREATE TABLE clickhouse_sink (" +
                        "  province_id BIGINT, " +
                        "  province_name STRING, " +
                        "  window_end STRING, " +
                        "  total_amount DECIMAL(16, 2), " +
                        "  PRIMARY KEY (province_id, window_end) NOT ENFORCED " +
                        ") WITH (" +
                        "  'connector' = 'clickhouse', " +  // 关键修改：使用 clickhouse 连接器
                        "  'url' = 'jdbc:clickhouse://node3:8123/default', " +
                        "  'table-name' = 'province_stats_2025', " +
                        "  'username' = 'default', " +
                        "  'password' = '', " +
                        // 可选优化参数
                        "  'sink.batch-size' = '1000', " +
                        "  'sink.flush-interval' = '1000', " +
                        "  'sink.max-retries' = '3' " +
                        ")"
        );

        // 4. 执行逻辑
        tableEnv.executeSql(
                "INSERT INTO clickhouse_sink " +
                        "SELECT " +
                        "  province_id, " +
                        "  'Province_' || CAST(province_id AS STRING) as province_name, " +
                        "  DATE_FORMAT(TUMBLE_END(rt, INTERVAL '10' SECOND), 'yyyy-MM-dd HH:mm:ss') as window_end, " +
                        "  SUM(final_total_amount) as total_amount " +
                        "FROM kafka_ods_source " +
                        "WHERE origin_table = 'order_info' " +
                        "GROUP BY " +
                        "  province_id, " +
                        "  TUMBLE(rt, INTERVAL '10' SECOND)"
        );
    }
}