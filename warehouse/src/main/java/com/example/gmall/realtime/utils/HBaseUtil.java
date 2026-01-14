package com.example.gmall.realtime.utils;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;

public class HBaseUtil {

    // 缓存连接，避免频繁创建销毁
    private static Connection connection = null;
    private static final ConcurrentHashMap<String, String> cache = new ConcurrentHashMap<>();

    static {
        try {
            Configuration conf = HBaseConfiguration.create();
            conf.set("hbase.zookeeper.quorum", "node1:2181");
            conf.set("hbase.zookeeper.property.clientPort", "2181");
            connection = ConnectionFactory.createConnection(conf);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    /**
     * 根据主键查询 HBase 表的某个字段
     * @param tableName HBase表名 (如 GMALL:DIM_BASE_PROVINCE)
     * @param rowKey 主键 ID
     * @param family 列族 (如 info)
     * @param column 列名 (如 name)
     * @return 字段值
     */
    public static String get(String tableName, String rowKey, String family, String column) {
        // 简单的本地缓存，生产环境建议用 Redis 或 Guava Cache
        String cacheKey = tableName + ":" + rowKey + ":" + column;
        if (cache.containsKey(cacheKey)) {
            return cache.get(cacheKey);
        }

        Table table = null;
        try {
            table = connection.getTable(TableName.valueOf(tableName));
            Get get = new Get(Bytes.toBytes(rowKey));
            Result result = table.get(get);

            byte[] valueBytes = result.getValue(Bytes.toBytes(family), Bytes.toBytes(column));
            if (valueBytes != null && valueBytes.length > 0) {
                String value = Bytes.toString(valueBytes);
                cache.put(cacheKey, value);
                return value;
            }
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            if (table != null) {
                try {
                    table.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
        return null; // 未找到
    }
}