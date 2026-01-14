package com.example.gmall.realtime.app.dwd;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.bean.AdClickLog;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import redis.clients.jedis.Jedis;

public class AdClickAnalysisApp {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);

        // 1. 读取 Kafka ods_base_db (Canal 数据)
        // 注意：这里复用了第一部分的 Topic
        String topic = "ods_base_db";
        String groupId = "ad_click_group_v2"; // 换个组名避免冲突
        DataStream<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer(topic, groupId));

        // 2. 过滤并转换为 POJO
        SingleOutputStreamOperator<AdClickLog> adLogDS = kafkaDS.map(line -> {
            try {
                JSONObject json = JSON.parseObject(line);
                String table = json.getString("table");
                String type = json.getString("type");

                // 只处理 ad_log 表的新增数据
                if ("ad_log".equals(table) && "INSERT".equals(type)) {
                    JSONArray dataArr = json.getJSONArray("data");
                    JSONObject data = dataArr.getJSONObject(0);

                    return new AdClickLog(
                            data.getLong("user_id"),
                            data.getLong("ad_id"),
                            data.getString("province"),
                            data.getString("city"),
                            System.currentTimeMillis() // 使用处理时间，或者解析 create_time
                    );
                }
                return null;
            } catch (Exception e) { return null; }
        }).filter(log -> log != null);

        // 3. 黑名单逻辑 (ProcessFunction 逻辑与之前完全一致)
        OutputTag<String> blackListTag = new OutputTag<String>("blacklist"){};

        SingleOutputStreamOperator<AdClickLog> filteredDS = adLogDS
                .keyBy(log -> log.getUserId() + "_" + log.getAdId())
                .process(new KeyedProcessFunction<String, AdClickLog, AdClickLog>() {

                    private ValueState<Long> countState;
                    private ValueState<Boolean> isSentState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        countState = getRuntimeContext().getState(new ValueStateDescriptor<>("count-state", Long.class));
                        isSentState = getRuntimeContext().getState(new ValueStateDescriptor<>("sent-state", Boolean.class));
                    }

                    @Override
                    public void processElement(AdClickLog value, Context ctx, Collector<AdClickLog> out) throws Exception {
                        Long count = countState.value();
                        if (count == null) count = 0L;

                        if (count == 0) {
                            long now = System.currentTimeMillis();
                            ctx.timerService().registerProcessingTimeTimer(now + 24 * 60 * 60 * 1000L);
                        }

                        Boolean isSent = isSentState.value();
                        if (isSent != null && isSent) {
                            return; // 黑名单拦截
                        }

                        count++;
                        countState.update(count);

                        // 阈值设为 20，方便测试
                        if (count > 20) {
                            isSentState.update(true);
                            ctx.output(blackListTag, JSON.toJSONString(value));
                        } else {
                            out.collect(value);
                        }
                    }

                    @Override
                    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AdClickLog> out) throws Exception {
                        countState.clear();
                        isSentState.clear();
                    }
                });

        // 4. 侧输出流写入 Redis (黑名单)
        filteredDS.getSideOutput(blackListTag).map(new RichMapFunction<String, String>() {
            Jedis jedis;
            @Override
            public void open(Configuration parameters) throws Exception {
                // 请替换你的 Redis 配置
                jedis = new Jedis("node4", 6379);
            }
            @Override
            public String map(String value) throws Exception {
                JSONObject json = JSON.parseObject(value);
                String user = json.getString("userId");
                jedis.sadd("blacklist", user);
                return "告警: 用户 " + user + " 已拉入黑名单";
            }
            @Override
            public void close() throws Exception {
                if(jedis!=null) jedis.close();
            }
        }).print("BLACK_LIST>>>");

        // 5. 主流数据 (可选：计算各省广告点击量)
        // 这一步是为了给前端展示 "区域订单交易情况" 之外的 "区域广告点击情况"
        // 如果不需要展示广告统计，这步可以省略，只需打印验证
        filteredDS.print("VALID_CLICK>>>");

        env.execute("AdClickAnalysisApp");
    }
}