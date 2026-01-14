package com.example.gmall.realtime.bean;

import java.math.BigDecimal;

/**
 * 交易域省份粒度统计实体类
 */
public class TradeProvinceStats {

    // 省份 ID
    private String provinceId;
    // 省份名称
    private String provinceName;
    // 订单总金额
    private BigDecimal totalAmount;
    // 订单总数
    private Long orderCount;
    // 统计时间戳 (窗口关闭时间)
    private Long ts;

    // 无参构造 (JSON反序列化必须要)
    public TradeProvinceStats() {
    }

    // 全参构造
    public TradeProvinceStats(String provinceId, String provinceName, BigDecimal totalAmount, Long orderCount, Long ts) {
        this.provinceId = provinceId;
        this.provinceName = provinceName;
        this.totalAmount = totalAmount;
        this.orderCount = orderCount;
        this.ts = ts;
    }

    // Getter & Setter 方法
    public String getProvinceId() {
        return provinceId;
    }

    public void setProvinceId(String provinceId) {
        this.provinceId = provinceId;
    }

    public String getProvinceName() {
        return provinceName;
    }

    public void setProvinceName(String provinceName) {
        this.provinceName = provinceName;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public void setTotalAmount(BigDecimal totalAmount) {
        this.totalAmount = totalAmount;
    }

    public Long getOrderCount() {
        return orderCount;
    }

    public void setOrderCount(Long orderCount) {
        this.orderCount = orderCount;
    }

    public Long getTs() {
        return ts;
    }

    public void setTs(Long ts) {
        this.ts = ts;
    }

    @Override
    public String toString() {
        return "TradeProvinceStats{" +
                "provinceId='" + provinceId + '\'' +
                ", provinceName='" + provinceName + '\'' +
                ", totalAmount=" + totalAmount +
                ", orderCount=" + orderCount +
                ", ts=" + ts +
                '}';
    }
}