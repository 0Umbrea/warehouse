package com.example.gmall.realtime.app.dws;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import redis.clients.jedis.Jedis;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;

/**
 * 实现功能 4: 每隔5分钟统计最近1小时各省内交易金额排名前3名的城市
 */
public class CityTopNApp {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        // 1. 读取 Kafka DWD 订单表
        DataStreamSource<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer("dwd_trade_order_info", "top3_city_group"));

        // 2. 解析并映射为 POJO
        SingleOutputStreamOperator<CityStats> cityStatsDS = kafkaDS.map(line -> {
            JSONObject json = JSON.parseObject(line);
            return new CityStats(
                    json.getString("province_id"),
                    json.getString("city"), // 假设 Mock 数据中有 city 字段，或者通过 lookup 补全
                    json.getBigDecimal("total_amount"),
                    1L,
                    0L
            );
        });

        // 3. 按照 (省份, 城市) 分组开窗聚合
        SingleOutputStreamOperator<CityStats> windowAggDS = cityStatsDS
                .keyBy(bean -> bean.provinceId + "_" + bean.cityName)
                .window(SlidingProcessingTimeWindows.of(Time.hours(1), Time.minutes(5)))
                .aggregate(new CityAggFunc(), new CityWindowFunc());

        // 4. 按照 (省份, 窗口结束时间) 分组，进行 TopN 排序
        SingleOutputStreamOperator<String> top3DS = windowAggDS
                .keyBy(bean -> bean.provinceId + "_" + bean.ts) // 必须带上窗口时间，否则不同窗口的数据会混在一起
                .process(new TopNProcessFunc(3));

        top3DS.print("Top3>>>");

        // 5. 写入 Redis (Key: top3_province_2026-01-03_12:00)
        top3DS.addSink(new RedisTopNSink());

        env.execute("CityTopNApp");
    }

    // --- 内部类与辅助函数 ---

    // 实体类
    public static class CityStats {
        public String provinceId;
        public String cityName;
        public BigDecimal amount;
        public Long count;
        public Long ts;
        // 构造、Getter、Setter、toString 略
        public CityStats(String p, String c, BigDecimal a, Long n, Long t) { provinceId=p; cityName=c; amount=a; count=n; ts=t; }
    }

    // 聚合函数：累加金额和订单数
    public static class CityAggFunc implements AggregateFunction<CityStats, CityStats, CityStats> {
        @Override
        public CityStats createAccumulator() { return new CityStats(null, null, BigDecimal.ZERO, 0L, 0L); }
        @Override
        public CityStats add(CityStats in, CityStats acc) {
            acc.amount = acc.amount.add(in.amount);
            acc.count += in.count;
            acc.provinceId = in.provinceId; // 记录一下元数据
            acc.cityName = in.cityName;
            return acc;
        }
        @Override
        public CityStats getResult(CityStats acc) { return acc; }
        @Override
        public CityStats merge(CityStats a, CityStats b) { return null; } // 不需要 merge
    }

    // 窗口函数：补充窗口时间
    public static class CityWindowFunc implements WindowFunction<CityStats, CityStats, String, TimeWindow> {
        @Override
        public void apply(String key, TimeWindow window, Iterable<CityStats> input, Collector<CityStats> out) {
            CityStats stats = input.iterator().next();
            stats.ts = window.getEnd();
            out.collect(stats);
        }
    }

    // TopN 处理函数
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
            // 注册定时器：窗口结束时间 + 1ms 触发排序
            ctx.timerService().registerProcessingTimeTimer(value.ts + 1);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
            ArrayList<CityStats> cityList = new ArrayList<>();
            for (CityStats stats : listState.get()) {
                cityList.add(stats);
            }
            // 排序 (倒序)
            cityList.sort((o1, o2) -> o2.amount.compareTo(o1.amount));

            // 取 TopN
            StringBuilder sb = new StringBuilder();
            // Redis Key 格式: top3:ProvinceID:WindowTime
            // 这里我们简化返回 JSON 字符串供 Sink 写入
            // 真实 Sink 逻辑：Key=top3_2026... Field=ProvinceId Value=ListJson

            ArrayList<CityStats> topList = new ArrayList<>();
            for (int i = 0; i < Math.min(topSize, cityList.size()); i++) {
                topList.add(cityList.get(i));
            }

            // 输出结果，交给 Sink 处理
            JSONObject result = new JSONObject();
            result.put("provinceId", cityList.get(0).provinceId); // 当前这组的省份
            result.put("ts", cityList.get(0).ts);
            result.put("top3", topList);

            out.collect(result.toJSONString());

            listState.clear();
        }
    }

    // 简易 Redis Sink
    public static class RedisTopNSink extends org.apache.flink.streaming.api.functions.sink.RichSinkFunction<String> {
        Jedis jedis;
        public void open(Configuration parameters) { jedis = new Jedis("node4", 6379); }
        public void invoke(String value, Context context) {
            JSONObject json = JSON.parseObject(value);
            String ts = new java.text.SimpleDateFormat("yyyy-MM-dd_HH:mm").format(new java.util.Date(json.getLong("ts")));
            String key = "top3_province:" + ts;
            String field = json.getString("provinceId");
            jedis.hset(key, field, json.getString("top3"));
            jedis.expire(key, 3600);
        }
        public void close() { jedis.close(); }
    }
}