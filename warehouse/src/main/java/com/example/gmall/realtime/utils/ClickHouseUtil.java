package com.example.gmall.realtime.utils;

import com.example.gmall.realtime.bean.ProvinceStats;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

import java.sql.PreparedStatement;
import java.sql.SQLException;

public class ClickHouseUtil {

    public static <T> SinkFunction<T> getJdbcSink(String sql) {
        return JdbcSink.<T>sink(
                sql,
                new JdbcStatementBuilder<T>() {
                    @Override
                    public void accept(PreparedStatement preparedStatement, T t) throws SQLException {
                        ProvinceStats provinceStats = (ProvinceStats) t;
                        preparedStatement.setString(1, provinceStats.getStt());
                        preparedStatement.setString(2, provinceStats.getEdt());
                        preparedStatement.setString(3, provinceStats.getProvince_id());
                        preparedStatement.setDouble(4, provinceStats.getOrder_amount());
                        preparedStatement.setLong(5, provinceStats.getTs());
                    }
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(5)
                        .withBatchIntervalMs(2000)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        // 确保使用新的驱动类名
                        .withDriverName("com.clickhouse.jdbc.ClickHouseDriver")
                        // 建议：如果升级驱动无效，加上 ?compress=0
                        .withUrl("jdbc:clickhouse://node3:8123/default?compress=0")
                        .build()
        );
    }
}