package com.example.gmall.realtime.app.dwd;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Arrays;
import java.util.List;

public class TableProcessFunction extends ProcessFunction<JSONObject, JSONObject> {

    // 定义侧输出流标签 (用于 HBase 数据)
    private OutputTag<JSONObject> hbaseTag;

    public TableProcessFunction(OutputTag<JSONObject> hbaseTag) {
        this.hbaseTag = hbaseTag;
    }

    @Override
    public void processElement(JSONObject jsonObject, Context context, Collector<JSONObject> collector) throws Exception {
        // 1. 获取表名和操作类型
        String table = jsonObject.getString("table");
        String type = jsonObject.getString("type");
        JSONArray dataArr = jsonObject.getJSONArray("data");

        // 2. 过滤无效数据
        // 如果数据为空，或者操作类型不是 insert/update/bootstrap-insert，则跳过
        // (注意：这里忽略了 delete，实时数仓通常只处理新增和变更，根据需求调整)
        if (dataArr == null || dataArr.isEmpty() ||
                !"INSERT".equals(type) && !"UPDATE".equals(type) && !"BOOTSTRAP-INSERT".equals(type)) {
            return;
        }

        // 3. 制定分流规则 (模拟配置表)
        // 维度表 -> HBase 表名
        String sinkTable = null;
        String sinkType = null; // "hbase" or "kafka"

        if ("base_province".equals(table)) {
            sinkType = "hbase";
            sinkTable = "GMALL:DIM_BASE_PROVINCE";
        } else if ("order_info".equals(table)) {
            sinkType = "kafka";
            sinkTable = "dwd_trade_order_info"; // 目标 Topic
        } else if ("order_detail".equals(table)) {
            sinkType = "kafka";
            sinkTable = "dwd_trade_order_detail"; // 目标 Topic
        } else {
            return; // 其他表暂时不处理
        }

        // 4. 遍历 data 数组 (Canal 可能一次发送多行)
        for (int i = 0; i < dataArr.size(); i++) {
            JSONObject record = dataArr.getJSONObject(i);

            // 增加目标表名字段，供 Sink 使用
            record.put("sink_table", sinkTable);

            // 5. 分流输出
            if ("hbase".equals(sinkType)) {
                // 输出到侧输出流 -> HBase
                context.output(hbaseTag, record);
            } else if ("kafka".equals(sinkType)) {
                // 输出到主流 -> Kafka
                collector.collect(record);
            }
        }
    }
}