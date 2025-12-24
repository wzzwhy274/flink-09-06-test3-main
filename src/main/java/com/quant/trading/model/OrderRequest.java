package com.quant.trading.model;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * 委托流数据模型
 * 数据结构: ["exchangeCode","rawdate","rawtime","orderId","exchangeOrderId","orderType","orderCode","orderPrice","orderQuantity"]
 */
public class OrderRequest implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String exchangeCode;      // 交易所代码
    private String rawDate;           // 原始日期
    private String rawTime;           // 原始时间
    private String orderId;           // 订单ID
    private String exchangeOrderId;   // 交易所订单ID
    private String orderType;         // 订单类型
    private String orderCode;         // 股票代码
    private Double orderPrice;        // 委托价格
    private Integer orderQuantity;    // 委托数量
    private LocalDateTime timestamp;  // 时间戳
    
    public OrderRequest() {}
    
    public OrderRequest(String exchangeCode, String rawDate, String rawTime, 
                       String orderId, String exchangeOrderId, String orderType,
                       String orderCode, Double orderPrice, Integer orderQuantity) {
        this.exchangeCode = exchangeCode;
        this.rawDate = rawDate;
        this.rawTime = rawTime;
        this.orderId = orderId;
        this.exchangeOrderId = exchangeOrderId;
        this.orderType = orderType;
        this.orderCode = orderCode;
        this.orderPrice = orderPrice;
        this.orderQuantity = orderQuantity;
        this.timestamp = LocalDateTime.now();
    }
    
    // Getters and Setters
    public String getExchangeCode() { return exchangeCode; }
    public void setExchangeCode(String exchangeCode) { this.exchangeCode = exchangeCode; }
    
    public String getRawDate() { return rawDate; }
    public void setRawDate(String rawDate) { this.rawDate = rawDate; }
    
    public String getRawTime() { return rawTime; }
    public void setRawTime(String rawTime) { this.rawTime = rawTime; }
    
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    
    public String getExchangeOrderId() { return exchangeOrderId; }
    public void setExchangeOrderId(String exchangeOrderId) { this.exchangeOrderId = exchangeOrderId; }
    
    public String getOrderType() { return orderType; }
    public void setOrderType(String orderType) { this.orderType = orderType; }
    
    public String getOrderCode() { return orderCode; }
    public void setOrderCode(String orderCode) { this.orderCode = orderCode; }
    
    public Double getOrderPrice() { return orderPrice; }
    public void setOrderPrice(Double orderPrice) { this.orderPrice = orderPrice; }
    
    public Integer getOrderQuantity() { return orderQuantity; }
    public void setOrderQuantity(Integer orderQuantity) { this.orderQuantity = orderQuantity; }
    
    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }
    
    /**
     * 判断是否为买单
     */
    public boolean isBuyOrder() {
        return "BUY".equalsIgnoreCase(orderType) || "1".equals(orderType);
    }
    
    /**
     * 判断是否为卖单
     */
    public boolean isSellOrder() {
        return "SELL".equalsIgnoreCase(orderType) || "2".equals(orderType);
    }
    
    /**
     * 获取总金额
     */
    public Double getTotalAmount() {
        return orderPrice * orderQuantity;
    }
    
    /**
     * 获取股票代码（symbol）
     * 在Kafka模式下使用exchangeCode作为symbol
     */
    public String getSymbol() {
        return exchangeCode;
    }
    
    /**
     * 获取事件时间戳（毫秒）
     * 用于Flink事件时间处理，从rawDate和rawTime解析
     * 使用北京时间（UTC+8）
     */
    public long getEventTimestamp() {
        try {
            // 验证rawDate是否有效（不为空、不为"0"、长度为8）
            if (rawDate == null || rawDate.isEmpty() || "0".equals(rawDate) || rawDate.length() != 8) {
                System.err.println("无效的日期字段: rawDate=" + rawDate + ", 使用当前时间");
                return System.currentTimeMillis();
            }
            
            // 验证日期格式是否正确（yyyyMMdd）
            try {
                int year = Integer.parseInt(rawDate.substring(0, 4));
                int month = Integer.parseInt(rawDate.substring(4, 6));
                int day = Integer.parseInt(rawDate.substring(6, 8));
                
                if (year < 2000 || year > 2100 || month < 1 || month > 12 || day < 1 || day > 31) {
                    System.err.println("日期字段超出有效范围: rawDate=" + rawDate + ", 使用当前时间");
                    return System.currentTimeMillis();
                }
            } catch (Exception e) {
                System.err.println("日期字段格式错误: rawDate=" + rawDate + ", 使用当前时间");
                return System.currentTimeMillis();
            }
            
            // 分析rawTime格式：92501610 是 HHmmssff 格式
            String normalizedTime = normalizeTimeString(rawTime);
            String dateTimeStr = rawDate + normalizedTime;
            
            DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS");
            LocalDateTime dateTime = LocalDateTime.parse(dateTimeStr, formatter);
            
            // 使用北京时间（UTC+8）转换为毫秒时间戳
            ZoneOffset beijingOffset = ZoneOffset.ofHours(8);
            return dateTime.toInstant(beijingOffset).toEpochMilli();
            
        } catch (Exception e) {
            System.err.println("解析事件时间失败: rawDate=" + rawDate + ", rawTime=" + rawTime + ", 错误: " + e.getMessage());
            // 如果解析失败，返回当前时间
            return System.currentTimeMillis();
        }
    }
    
    /**
     * 标准化时间字符串格式
     * 将各种时间格式转换为 HHmmssSSS
     * 支持格式：HHmmssff（百分之一秒）、HHmmssSSS（毫秒）等
     */
    private String normalizeTimeString(String timeStr) {
        if (timeStr == null || timeStr.isEmpty()) {
            return "000000000";
        }
        
        // 移除所有非数字字符
        String digits = timeStr.replaceAll("\\D", "");
        
        // 分析时间格式：92501610 可能是 HHmmssff 格式
        // 其中 ff 是百分之一秒（centiseconds）
        if (digits.length() == 8) {
            // 假设格式是 HHmmssff
            String hh = digits.substring(0, 2);
            String mm = digits.substring(2, 4);
            String ss = digits.substring(4, 6);
            String ff = digits.substring(6, 8); // 百分之一秒
            
            // 验证时间有效性
            int hour = Integer.parseInt(hh);
            int minute = Integer.parseInt(mm);
            int second = Integer.parseInt(ss);
            int centisecond = Integer.parseInt(ff);
            
            if (hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59 && 
                second >= 0 && second <= 59 && centisecond >= 0 && centisecond <= 99) {
                // 将百分之一秒转换为毫秒（乘以10）
                String millis = String.format("%03d", centisecond * 10);
                return hh + mm + ss + millis;
            }
        }
        
        // 根据长度进行处理
        switch (digits.length()) {
            case 6: // HHmmss
                return digits + "000"; // 补充毫秒
            case 7: // HHmmssS
                return digits + "00";  // 补充毫秒
            case 9: // HHmmssSSS
                return digits;
            default:
                // 对于其他长度，尝试解析
                if (digits.length() >= 6) {
                    // 取前6位作为HHmmss，剩余作为毫秒
                    String hhmmss = digits.substring(0, 6);
                    
                    // 验证时间有效性
                    try {
                        int hour = Integer.parseInt(hhmmss.substring(0, 2));
                        int minute = Integer.parseInt(hhmmss.substring(2, 4));
                        int second = Integer.parseInt(hhmmss.substring(4, 6));
                        
                        if (hour >= 0 && hour <= 23 && minute >= 0 && minute <= 59 && 
                            second >= 0 && second <= 59) {
                            
                            String millis = digits.length() > 6 ? digits.substring(6) : "000";
                            
                            // 确保毫秒部分是3位
                            if (millis.length() > 3) {
                                millis = millis.substring(0, 3);
                            } else if (millis.length() < 3) {
                                millis = String.format("%-3s", millis).replace(' ', '0');
                            }
                            
                            return hhmmss + millis;
                        }
                    } catch (NumberFormatException e) {
                        // 解析失败，使用默认时间
                    }
                }
                
                // 长度不足或格式无效，使用默认时间
                return "000000000";
        }
    }
    
    @Override
    public String toString() {
        return String.format("OrderRequest{exchangeCode='%s', orderCode='%s', orderType='%s', " +
                           "orderPrice=%.2f, orderQuantity=%d, timestamp=%s}",
                           exchangeCode, orderCode, orderType, orderPrice, orderQuantity, 
                           timestamp.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
    }
}
