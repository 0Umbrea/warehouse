package com.example.gmall.realtime.app.dws;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.bean.TradeProvinceStats;
import com.example.gmall.realtime.utils.HBaseUtil;
import com.example.gmall.realtime.utils.MyKafkaUtil; // 假设你已有或使用下文提供的简易版
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.time.Duration;

public class OrderWindowStatsApp {

    public static void main(String[] args) throws Exception {
        // 1. 环境初始化
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        // 生产环境建议开启 EventTime 和 Checkpoint
        // env.enableCheckpointing(5000L);

        // 2. 从 Kafka 读取事实数据 (dwd_trade_order_info)
        // 注意：Topic 必须与 BaseDBApp 分流时的一致
        String topic = "dwd_trade_order_info";
        String groupId = "dws_order_stats_group";

        // 简易 Kafka Consumer 构建 (请替换为你自己的工具类或标准代码)
        DataStream<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer(topic, groupId));

        // 3. 转换为 Java Bean 并关联维度
        SingleOutputStreamOperator<TradeProvinceStats> statsDS = kafkaDS.map(new MapFunction<String, TradeProvinceStats>() {
            @Override
            public TradeProvinceStats map(String value) throws Exception {
                JSONObject json = JSON.parseObject(value);

                String provinceId = json.getString("province_id");
                BigDecimal amount = json.getBigDecimal("total_amount");

                // 关联 HBase 维度 (表名: GMALL:DIM_BASE_PROVINCE, 列族: info, 列: name)
                String provinceName = HBaseUtil.get("GMALL:DIM_BASE_PROVINCE", provinceId, "info", "name");
                if (provinceName == null) provinceName = "未知省份_" + provinceId;

                return new TradeProvinceStats(
                        provinceId,
                        provinceName,
                        amount,
                        1L, // 订单数记为1
                        0L  // 时间戳在窗口闭合时填充
                );
            }
        });

        // 4. 水印策略 (这里使用处理时间 ProcessingTime 简化，若用 EventTime 需提取 create_time)
        // 本示例直接使用 SlidingProcessingTimeWindows，无需 WatermarkStrategy

        // 5. 开窗聚合 (KeyBy -> Window -> Aggregate)
        SingleOutputStreamOperator<TradeProvinceStats> resultDS = statsDS
                .keyBy(TradeProvinceStats::getProvinceId)
                .window(SlidingProcessingTimeWindows.of(Time.hours(1), Time.minutes(5)))
                .reduce(new ReduceFunction<TradeProvinceStats>() {
                    @Override
                    public TradeProvinceStats reduce(TradeProvinceStats value1, TradeProvinceStats value2) throws Exception {
                        // 累加金额
                        value1.setTotalAmount(value1.getTotalAmount().add(value2.getTotalAmount()));
                        // 累加订单数
                        value1.setOrderCount(value1.getOrderCount() + value2.getOrderCount());
                        return value1;
                    }
                }, new WindowFunction<TradeProvinceStats, TradeProvinceStats, String, TimeWindow>() {
                    @Override
                    public void apply(String provinceId, TimeWindow window, Iterable<TradeProvinceStats> input, Collector<TradeProvinceStats> out) throws Exception {
                        TradeProvinceStats aggStats = input.iterator().next();
                        // 补充窗口结束时间，用于 Redis Key
                        aggStats.setTs(window.getEnd());
                        out.collect(aggStats);
                    }
                });

        // 6. 打印测试 (可选)
        resultDS.print("Result>>>");

        // 7. 写入 Redis
        resultDS.addSink(new MyRedisSink());

        env.execute("OrderWindowStatsApp");
    }
}