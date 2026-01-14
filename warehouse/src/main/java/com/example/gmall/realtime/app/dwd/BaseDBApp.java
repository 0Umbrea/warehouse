package com.example.gmall.realtime.app.dwd;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.example.gmall.realtime.bean.TableProcess;
import com.example.gmall.realtime.utils.MyKafkaUtil;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerRecord;
import java.util.Properties;

// 这是一个简化的分流逻辑示例
public class BaseDBApp {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(4);
        // 开启 Checkpoint (生产环境必须，你现在的启动命令禁用了，建议后续开启)
        // env.enableCheckpointing(5000L);

        // 1. 读取 Kafka ods_base_db
        String topic = "ods_base_db";
        String groupId = "base_db_app_group";
        DataStreamSource<String> kafkaDS = env.addSource(MyKafkaUtil.getKafkaConsumer(topic, groupId));

        // 2. ETL & 转换 JSON
        SingleOutputStreamOperator<JSONObject> jsonObjDS = kafkaDS.map(JSON::parseObject)
                .filter(json -> json.getString("table") != null && json.getString("data") != null);

        // 3. 分流 (侧输出流写 HBase，主流写 Kafka)
        OutputTag<JSONObject> hbaseTag = new OutputTag<JSONObject>("hbase-tag") {};

        SingleOutputStreamOperator<JSONObject> kafkaDwdDS = jsonObjDS.process(new TableProcessFunction(hbaseTag));

        // 4. 获取侧输出流 (维度数据) -> 写入 HBase
        DataStream<JSONObject> hbaseDS = kafkaDwdDS.getSideOutput(hbaseTag);
        hbaseDS.addSink(new DimHbaseSink());

        Properties producerProps = new Properties();
        producerProps.setProperty("bootstrap.servers", "node1:9092,node2:9092,node3:9092"); // Kafka集群地址
        producerProps.setProperty("transaction.timeout.ms", "60000"); // 事务超时时间

        // 5. 主流 (事实数据) -> 写入 Kafka
        FlinkKafkaProducer<JSONObject> kafkaSink = new FlinkKafkaProducer<>(
                "default_topic", // 默认 topic，实际会被覆盖
                new KafkaSerializationSchema<JSONObject>() {
                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(JSONObject element, Long timestamp) {
                        // 从数据中获取目标 Topic
                        String topic = element.getString("sink_table");
                        // 移除 sink_table 字段，保持数据纯净 (可选)
                        element.remove("sink_table");
                        return new ProducerRecord<>(topic, element.toJSONString().getBytes());
                    }
                },
                producerProps, // Kafka 配置 Properties
                FlinkKafkaProducer.Semantic.EXACTLY_ONCE
        );

        kafkaDwdDS.addSink(kafkaSink);

        env.execute("BaseDBApp");
    }
}