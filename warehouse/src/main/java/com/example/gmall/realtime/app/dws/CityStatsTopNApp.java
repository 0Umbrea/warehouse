package com.example.gmall.realtime.app.dws;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.math.BigDecimal;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

public class CityStatsTopNApp {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        // 1. 读取 DWD 数据
        DataStreamSource<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer("dwd_trade_order_info", "city_stats_group"));

        // 2. 转换为 POJO
        SingleOutputStreamOperator<CityStats> cityStatsDS = kafkaDS.map(line -> {
            JSONObject json = JSON.parseObject(line);
            return new CityStats(
                    json.getString("province_id"),
                    json.getString("city_name"),
                    json.getBigDecimal("total_amount"),
                    1L,
                    0L
            );
        }).filter(bean -> bean.cityName != null); // 过滤掉没有城市的脏数据

        // 3. 开窗聚合 (按 省份+城市 分组) -> 解决功能 3 (基础统计)
        SingleOutputStreamOperator<CityStats> windowAggDS = cityStatsDS
                .keyBy(bean -> bean.provinceId + "_" + bean.cityName)
                .window(SlidingProcessingTimeWindows.of(Time.hours(1), Time.minutes(5)))
                .aggregate(new CityAggFunc(), new CityWindowFunc());

        // 4. 写入 Redis (功能3: 城市级统计)
        // Key: city_stats:2026-01-03_12:00
        windowAggDS.addSink(new RedisCityStatsSink());

        // 5. TopN 处理 (按 省份+窗口时间 分组) -> 解决功能 4
        SingleOutputStreamOperator<String> top3DS = windowAggDS
                .keyBy(bean -> bean.provinceId + "_" + bean.ts)
                .process(new TopNProcessFunc(3));

        // 6. 写入 Redis (功能4: Top3)
        // Key: top3_province:2026-01-03_12:00
        top3DS.addSink(new RedisTopNSink());

        env.execute("CityStatsTopNApp");
    }

    // --- 实体类 ---
    public static class CityStats {
        public String provinceId;
        public String cityName;
        public BigDecimal amount;
        public Long count;
        public Long ts;
        public CityStats() {}
        public CityStats(String p, String c, BigDecimal a, Long n, Long t) { provinceId=p; cityName=c; amount=a; count=n; ts=t; }
    }

    // --- 聚合逻辑 ---
    public static class CityAggFunc implements AggregateFunction<CityStats, CityStats, CityStats> {
        @Override
        public CityStats createAccumulator() { return new CityStats(null, null, BigDecimal.ZERO, 0L, 0L); }
        @Override
        public CityStats add(CityStats in, CityStats acc) {
            acc.amount = acc.amount.add(in.amount);
            acc.count += in.count;
            acc.provinceId = in.provinceId;
            acc.cityName = in.cityName;
            return acc;
        }
        @Override
        public CityStats getResult(CityStats acc) { return acc; }
        @Override
        public CityStats merge(CityStats a, CityStats b) { return null; }
    }

    public static class CityWindowFunc implements WindowFunction<CityStats, CityStats, String, TimeWindow> {
        @Override
        public void apply(String key, TimeWindow window, Iterable<CityStats> input, Collector<CityStats> out) {
            CityStats stats = input.iterator().next();
            stats.ts = window.getEnd();
            out.collect(stats);
        }
    }

    // --- TopN 逻辑 ---
    public static class TopNProcessFunc extends KeyedProcessFunction<String, CityStats, String> {
        private int topSize;
        private ListState<CityStats> listState;
        public TopNProcessFunc(int topSize) { this.topSize = topSize; }
        @Override
        public void open(Configuration parameters) {
            listState = getRuntimeContext().getListState(new ListStateDescriptor<>("list-state", CityStats.class));
        }
        @Override
        public void processElement(CityStats value, Context ctx, Collector<String> out) throws Exception {
            listState.add(value);
            ctx.timerService().registerProcessingTimeTimer(value.ts + 1);
        }
        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
            List<CityStats> all = new ArrayList<>();
            for (CityStats s : listState.get()) all.add(s);
            all.sort((o1, o2) -> o2.amount.compareTo(o1.amount)); // 降序

            List<CityStats> top = new ArrayList<>();
            for (int i = 0; i < Math.min(topSize, all.size()); i++) top.add(all.get(i));

            JSONObject json = new JSONObject();
            json.put("provinceId", all.get(0).provinceId);
            json.put("data", top);
            json.put("ts", all.get(0).ts);

            out.collect(json.toJSONString());
            listState.clear();
        }
    }

    // --- Redis Sinks ---
    public static class RedisCityStatsSink extends RichSinkFunction<CityStats> {
        Jedis jedis;
        public void open(Configuration parameters) { jedis = new Jedis("node4", 6379); }
        public void invoke(CityStats value, Context context) {
            String ts = new SimpleDateFormat("yyyy-MM-dd_HH:mm").format(new Date(value.ts));
            String key = "city_stats:" + ts;
            // Field: province_city, Value: json
            jedis.hset(key, value.provinceId + "_" + value.cityName, JSON.toJSONString(value));
            jedis.expire(key, 3600);
        }
        public void close() { if(jedis!=null) jedis.close(); }
    }

    public static class RedisTopNSink extends RichSinkFunction<String> {
        Jedis jedis;
        public void open(Configuration parameters) { jedis = new Jedis("node4", 6379); }
        public void invoke(String value, Context context) {
            JSONObject json = JSON.parseObject(value);
            String ts = new SimpleDateFormat("yyyy-MM-dd_HH:mm").format(new Date(json.getLong("ts")));
            String key = "top3_province:" + ts;
            jedis.hset(key, json.getString("provinceId"), json.getString("data"));
            jedis.expire(key, 3600);
        }
        public void close() { if(jedis!=null) jedis.close(); }
    }
}