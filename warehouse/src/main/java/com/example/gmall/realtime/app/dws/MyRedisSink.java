package com.example.gmall.realtime.app.dws;

import com.alibaba.fastjson.JSON;
import com.example.gmall.realtime.bean.TradeProvinceStats;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;

public class MyRedisSink extends RichSinkFunction<TradeProvinceStats> {

    private Jedis jedis;

    @Override
    public void open(Configuration parameters) throws Exception {
        // 连接 Redis (根据你的配置修改 Host)
        jedis = new Jedis("node4", 6379);
        // 如果有密码: jedis.auth("password");
    }

    @Override
    public void invoke(TradeProvinceStats value, Context context) throws Exception {
        // Redis 存储设计：
        // 需求：每隔5分钟统计最近1小时
        // Key:  province_stats:2026-01-03_12:00 (窗口结束时间)
        // Field: province_id
        // Value: JSON String (TradeProvinceStats)

        // 1. 构建 Key (使用窗口结束时间区分不同批次)
        // 这里的 ts 是窗口关闭时间
        String windowTime = new java.text.SimpleDateFormat("yyyy-MM-dd_HH:mm").format(new java.util.Date(value.getTs()));
        String redisKey = "province_stats:" + windowTime;

        // 2. 构建 Field 和 Value
        String field = value.getProvinceId();
        String val = JSON.toJSONString(value);

        // 3. 写入 Hash 结构
        jedis.hset(redisKey, field, val);

        // 4. 设置过期时间 (例如保留24小时，防止 Redis 爆满)
        jedis.expire(redisKey, 60 * 60 * 24);
    }

    @Override
    public void close() throws Exception {
        if (jedis != null) {
            jedis.close();
        }
    }
}