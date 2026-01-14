package com.example.gmall.realtime.app.dwd;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

// 日志分流 App
public class BaseLogApp {
    public static void main(String[] args) throws Exception {
        // 1. 获取执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 开发测试设为1，生产环境设为4

        // 2. 读取 Kafka ODS_BASE_LOG 数据
        String topic = "ODS_BASE_LOG";
        String groupId = "base_log_app_group";
        DataStreamSource<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer(topic, groupId));

        // 3. 将 JSON 字符串转换为 JSONObject，并处理脏数据
        // 定义侧输出流标签：用于存放脏数据
        OutputTag<String> dirtyTag = new OutputTag<String>("dirty"){};

        SingleOutputStreamOperator<JSONObject> jsonObjDS = kafkaDS.process(new ProcessFunction<String, JSONObject>() {
            @Override
            public void processElement(String value, Context ctx, Collector<JSONObject> out) {
                try {
                    JSONObject jsonObject = JSON.parseObject(value);
                    out.collect(jsonObject);
                } catch (Exception e) {
                    // 解析失败，放入侧输出流
                    ctx.output(dirtyTag, value);
                }
            }
        });

        // 4. 核心逻辑：分流 (启动日志 -> 侧输出流; 曝光日志 -> 侧输出流; 页面日志 -> 主流)
        OutputTag<String> startTag = new OutputTag<String>("start"){};
        OutputTag<String> displayTag = new OutputTag<String>("display"){};

        SingleOutputStreamOperator<String> pageDS = jsonObjDS.process(new ProcessFunction<JSONObject, String>() {
            @Override
            public void processElement(JSONObject json, Context ctx, Collector<String> out) {
                // A. 提取 "start" 字段，如果不为空，则是启动日志
                String start = json.getString("start");
                if (start != null && start.length() > 0) {
                    ctx.output(startTag, json.toJSONString());
                } else {
                    // B. 如果不是启动日志，则一定是页面日志，先将页面日志放入主流
                    out.collect(json.toJSONString());

                    // C. 检查是否有 "displays" 曝光数据
                    JSONArray displays = json.getJSONArray("displays");
                    if (displays != null && displays.size() > 0) {
                        String pageId = json.getJSONObject("page").getString("page_id");
                        for (int i = 0; i < displays.size(); i++) {
                            JSONObject display = displays.getJSONObject(i);
                            // 把页面ID加进去，方便后续分析
                            display.put("page_id", pageId);
                            ctx.output(displayTag, display.toJSONString());
                        }
                    }
                }
            }
        });

        // 5. 提取侧输出流
        DataStream<String> startDS = pageDS.getSideOutput(startTag);
        DataStream<String> displayDS = pageDS.getSideOutput(displayTag);

        // 6. 将不同流写入 Kafka 不同的 Topic
        startDS.addSink(MyKafkaUtil.getKafkaProducer("DWD_START_LOG"));
        displayDS.addSink(MyKafkaUtil.getKafkaProducer("DWD_DISPLAY_LOG"));
        pageDS.addSink(MyKafkaUtil.getKafkaProducer("DWD_PAGE_LOG"));

        // 7. 打印测试 (可选)
        startDS.print("Start >>> ");
        pageDS.print("Page >>> ");

        // 8. 执行
        env.execute("BaseLogApp");
    }
}