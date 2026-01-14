package com.example.gmall.realtime.utils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Random;

public class MockLogGenerator {
    public static void main(String[] args) throws InterruptedException, ClassNotFoundException, SQLException {
        // 1. JDBC 配置
        Class.forName("com.mysql.jdbc.Driver");
        String url = "jdbc:mysql://node1:3306/gmall?useUnicode=true&characterEncoding=utf-8&useSSL=false";
        Connection conn = DriverManager.getConnection(url, "node1", "umbrea..");

        Random random = new Random();

        // 基础数据池
        Long[] userIds = new Long[200];
        for(int i=0; i<200; i++) userIds[i] = (long)(i+1);

        Long[] adIds = {101L, 102L, 103L, 104L, 105L};
        String[] provinces = {"北京", "上海", "广东", "浙江", "江苏", "山东", "河南", "四川", "湖北", "湖南", "福建", "安徽", "河北", "陕西", "辽宁"};
        String[][] cityMap = {
                {"北京市"}, {"上海市"}, {"广州市", "深圳市"}, {"杭州市", "宁波市"}, {"南京市", "苏州市"},
                {"青岛市", "济南市"}, {"郑州市"}, {"成都市"}, {"武汉市"}, {"长沙市"},
                {"厦门市", "福州市"}, {"合肥市"}, {"石家庄市"}, {"西安市"}, {"沈阳市"}
        };

        String[] couriers = {"顺丰速运", "京东物流", "圆通速递", "中通快递", "EMS", "极兔速递", "韵达快运"};
        String[] channels = {"抖音直播", "微信小程序", "APP首页", "Web官网", "线下扫码", "拼多多跳转", "小红书种草"};
        // 确保包含所有分类
        String[] categories = {"电子数码", "潮流服饰", "家居日用", "美妆护肤", "食品饮料", "母婴用品", "运动户外", "图书文具"};
        String[] expenseTypes = {"物流运费", "包装耗材", "货物保险", "营销推广", "平台技术费"};
        String[] orderStatuses = {"1001", "1002", "1003", "1004", "1005"};

        System.out.println("🚀 实时数据流模拟启动 (高速模式: 5-10条/秒)...");

        while (true) {
            // 每次生成 5-10 条数据，让图表变化肉眼可见
            int batchSize = random.nextInt(6) + 5;

            for (int i = 0; i < batchSize; i++) {
                insertAdLog(conn, random, userIds, adIds, provinces, cityMap);
                insertOrderInfo(conn, random, userIds, provinces, cityMap, couriers, channels, orderStatuses, categories);

                // 必须每次都插入费用，保证费用占比图表变化
                insertFinancialLog(conn, random, provinces, expenseTypes);
            }

            // 更新用户行为 (影响雷达图)
            if (random.nextBoolean()) {
                insertUserBehavior(conn, random, userIds);
            }

            System.out.println(">>> 实时写入 " + batchSize + " 笔订单及关联数据...");

            // 休眠 1 秒
            Thread.sleep(1000);
        }
    }

    private static void insertAdLog(Connection conn, Random random, Long[] userIds, Long[] adIds, String[] provinces, String[][] cityMap) throws SQLException {
        String sql = "INSERT INTO ad_log (user_id, ad_id, province, city, create_time) VALUES (?, ?, ?, ?, NOW())";
        PreparedStatement pstmt = conn.prepareStatement(sql);
        int pIdx = random.nextInt(provinces.length);
        pstmt.setLong(1, userIds[random.nextInt(userIds.length)]);
        pstmt.setLong(2, adIds[random.nextInt(adIds.length)]);
        pstmt.setString(3, provinces[pIdx]);
        pstmt.setString(4, cityMap[pIdx][random.nextInt(cityMap[pIdx].length)]);
        pstmt.execute();
        pstmt.close();
    }

    private static void insertOrderInfo(Connection conn, Random random, Long[] userIds, String[] provinces, String[][] cityMap, String[] couriers, String[] channels, String[] orderStatuses, String[] categories) throws SQLException {
        String sql = "INSERT INTO order_info (consignee, total_amount, order_status, user_id, province_id, " +
                "courier_company, source_channel, shipping_fee, city_name, category_name, create_time) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())";
        PreparedStatement pstmt = conn.prepareStatement(sql);
        int pIdx = random.nextInt(provinces.length);

        pstmt.setString(1, "User" + random.nextInt(1000));
        pstmt.setDouble(2, 50 + random.nextDouble() * 1000);
        // 增加成功单的比例
        String status = orderStatuses[random.nextInt(orderStatuses.length)];
        if(random.nextInt(10) < 6) status = "1003";

        pstmt.setString(3, status);
        pstmt.setLong(4, userIds[random.nextInt(userIds.length)]);
        pstmt.setLong(5, (long) (pIdx + 1));
        pstmt.setString(6, couriers[random.nextInt(couriers.length)]);
        pstmt.setString(7, channels[random.nextInt(channels.length)]);
        pstmt.setDouble(8, random.nextDouble() * 20);
        pstmt.setString(9, cityMap[pIdx][random.nextInt(cityMap[pIdx].length)]);
        pstmt.setString(10, categories[random.nextInt(categories.length)]);

        pstmt.execute();
        pstmt.close();
    }

    private static void insertFinancialLog(Connection conn, Random random, String[] provinces, String[] expenseTypes) throws SQLException {
        String sql = "INSERT INTO financial_log (province_id, expense_type, amount, create_time) VALUES (?, ?, ?, NOW())";
        PreparedStatement pstmt = conn.prepareStatement(sql);
        int pIdx = random.nextInt(provinces.length);
        pstmt.setLong(1, (long) (pIdx + 1));
        pstmt.setString(2, expenseTypes[random.nextInt(expenseTypes.length)]);
        pstmt.setDouble(3, 10 + random.nextDouble() * 100); // 金额累加
        pstmt.execute();
        pstmt.close();
    }

    private static void insertUserBehavior(Connection conn, Random random, Long[] userIds) throws SQLException {
        String sql = "REPLACE INTO user_behavior_stats (user_id, is_consumed, first_order_amount, favorite_count, page_view_count, dt) " +
                "VALUES (?, ?, ?, ?, ?, CURRENT_DATE())";
        PreparedStatement pstmt = conn.prepareStatement(sql);
        pstmt.setLong(1, userIds[random.nextInt(userIds.length)]);
        pstmt.setInt(2, random.nextBoolean() ? 1 : 0);
        pstmt.setDouble(3, random.nextDouble() * 500);
        pstmt.setInt(4, random.nextInt(100));
        pstmt.setInt(5, random.nextInt(1000));
        pstmt.execute();
        pstmt.close();
    }
}