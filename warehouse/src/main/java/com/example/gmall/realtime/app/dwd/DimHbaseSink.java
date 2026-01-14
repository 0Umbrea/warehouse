package com.example.gmall.realtime.app.dwd;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

import java.util.Set;

public class DimHbaseSink extends RichSinkFunction<JSONObject> {

    private Connection connection;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 1. 初始化 HBase 连接
        org.apache.hadoop.conf.Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", "node1:2181"); // 你的 Zookeeper 地址
        conf.set("hbase.zookeeper.property.clientPort", "2181");

        connection = ConnectionFactory.createConnection(conf);
    }

    @Override
    public void invoke(JSONObject value, Context context) throws Exception {
        // value 格式: {"id":1, "name":"北京", ..., "sink_table":"GMALL:DIM_BASE_PROVINCE"}

        String tableNameStr = value.getString("sink_table");
        String rowKey = value.getString("id"); // 假设主键都是 id

        if (tableNameStr == null || rowKey == null) {
            return;
        }

        // 2. 获取表对象
        Table table = connection.getTable(TableName.valueOf(tableNameStr));

        try {
            // 3. 构建 Put 对象
            Put put = new Put(Bytes.toBytes(rowKey));

            // 4. 遍历 JSON 所有字段，写入 HBase
            // 假设所有数据都写入 'info' 列族
            Set<String> keys = value.keySet();
            for (String key : keys) {
                if ("sink_table".equals(key)) {
                    continue; // 跳过元数据字段
                }
                String v = value.getString(key);
                if (v != null) {
                    put.addColumn(Bytes.toBytes("info"), Bytes.toBytes(key), Bytes.toBytes(v));
                }
            }

            // 5. 执行插入
            table.put(put);
        } finally {
            // 务必关闭 table 对象，释放轻量级资源
            if (table != null) table.close();
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        // 6. 关闭连接
        if (connection != null) {
            connection.close();
        }
    }
}