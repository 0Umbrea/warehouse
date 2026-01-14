package com.example.gmall.realtime.utils;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.flink.streaming.connectors.kafka.KafkaSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

public class MyKafkaUtil {
    private static String KAFKA_SERVER = "node1:9092,node2:9092,node3:9092";

    // 1. 获取 Kafka 消费者 (Source)
    public static FlinkKafkaConsumer<String> getKafkaConsumer(String topic, String groupId) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", KAFKA_SERVER);
        props.setProperty("group.id", groupId);
        props.setProperty("auto.offset.reset", "latest"); // 默认从最新的开始消费

        return new FlinkKafkaConsumer<>(topic, new SimpleStringSchema(), props);
    }

    // 2. 获取 Kafka 生产者 (Sink) - [关键修复]
    public static FlinkKafkaProducer<String> getKafkaProducer(String topic) {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", KAFKA_SERVER);
        // 设置事务超时时间为 15 分钟 (900000ms)，必须写成数字字符串
        props.setProperty("transaction.timeout.ms", "900000");

        return new FlinkKafkaProducer<>(
                topic, // 默认 Topic
                new KafkaSerializationSchema<String>() {
                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(String element, Long timestamp) {
                        if (element == null) {
                            return null;
                        }
                        // 将字符串转为字节数组并发送到指定 Topic
                        return new ProducerRecord<>(topic, element.getBytes(StandardCharsets.UTF_8));
                    }
                },
                props,
                FlinkKafkaProducer.Semantic.EXACTLY_ONCE // 精确一次语义
        );
    }
}