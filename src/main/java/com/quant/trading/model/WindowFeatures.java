package com.quant.trading.model;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * 窗口特征数据模型
 * 包含委托流特征、订单流特征和关联特征
 */
public class WindowFeatures implements Serializable {
    private static final long serialVersionUID = 1L;
    
    private String symbol;                    // 股票代码
    private LocalDateTime windowStart;        // 窗口开始时间
    private LocalDateTime windowEnd;          // 窗口结束时间
    
    // 委托流特征
    private Integer totalOrderCount;          // 总委托数
    private Double buyOrderRatio;             // 买单比例
    private Double sellOrderRatio;            // 卖单比例
    private Double avgOrderPrice;             // 平均委托价格
    private Double orderVolumeVolatility;     // 委托量波动率
    
    // 订单流特征
    private Integer totalTradeCount;          // 总成交笔数
    private Integer totalTradeVolume;         // 总成交量
    private Double totalTradeAmount;          // 总成交金额
    private Double avgTradePrice;             // 平均成交价格
    
    // 关联特征
    private Double orderFillRate;             // 委托成交率
    private Double priceSlippage;             // 价格滑点
    private Double avgOrderTradeLatency;      // 平均委托成交时延
    
    // 预测相关
    private String predictedTrend;            // 预测趋势 (UP/DOWN/FLAT)
    private String actualTrend;               // 实际趋势 (UP/DOWN/FLAT)
    private Boolean isPredictionCorrect;      // 预测是否正确
    private Double reward;                    // 奖励值
    
    public WindowFeatures() {}
    
    public WindowFeatures(String symbol, LocalDateTime windowStart, LocalDateTime windowEnd) {
        this.symbol = symbol;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
    }
    
    // Getters and Setters
    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    
    public LocalDateTime getWindowStart() { return windowStart; }
    public void setWindowStart(LocalDateTime windowStart) { this.windowStart = windowStart; }
    
    public LocalDateTime getWindowEnd() { return windowEnd; }
    public void setWindowEnd(LocalDateTime windowEnd) { this.windowEnd = windowEnd; }
    
    public Integer getTotalOrderCount() { return totalOrderCount; }
    public void setTotalOrderCount(Integer totalOrderCount) { this.totalOrderCount = totalOrderCount; }
    
    public Double getBuyOrderRatio() { return buyOrderRatio; }
    public void setBuyOrderRatio(Double buyOrderRatio) { this.buyOrderRatio = buyOrderRatio; }
    
    public Double getSellOrderRatio() { return sellOrderRatio; }
    public void setSellOrderRatio(Double sellOrderRatio) { this.sellOrderRatio = sellOrderRatio; }
    
    public Double getAvgOrderPrice() { return avgOrderPrice; }
    public void setAvgOrderPrice(Double avgOrderPrice) { this.avgOrderPrice = avgOrderPrice; }
    
    public Double getOrderVolumeVolatility() { return orderVolumeVolatility; }
    public void setOrderVolumeVolatility(Double orderVolumeVolatility) { this.orderVolumeVolatility = orderVolumeVolatility; }
    
    public Integer getTotalTradeCount() { return totalTradeCount; }
    public void setTotalTradeCount(Integer totalTradeCount) { this.totalTradeCount = totalTradeCount; }
    
    public Integer getTotalTradeVolume() { return totalTradeVolume; }
    public void setTotalTradeVolume(Integer totalTradeVolume) { this.totalTradeVolume = totalTradeVolume; }
    
    public Double getTotalTradeAmount() { return totalTradeAmount; }
    public void setTotalTradeAmount(Double totalTradeAmount) { this.totalTradeAmount = totalTradeAmount; }
    
    public Double getAvgTradePrice() { return avgTradePrice; }
    public void setAvgTradePrice(Double avgTradePrice) { this.avgTradePrice = avgTradePrice; }
    
    public Double getOrderFillRate() { return orderFillRate; }
    public void setOrderFillRate(Double orderFillRate) { this.orderFillRate = orderFillRate; }
    
    public Double getPriceSlippage() { return priceSlippage; }
    public void setPriceSlippage(Double priceSlippage) { this.priceSlippage = priceSlippage; }
    
    public Double getAvgOrderTradeLatency() { return avgOrderTradeLatency; }
    public void setAvgOrderTradeLatency(Double avgOrderTradeLatency) { this.avgOrderTradeLatency = avgOrderTradeLatency; }
    
    public String getPredictedTrend() { return predictedTrend; }
    public void setPredictedTrend(String predictedTrend) { this.predictedTrend = predictedTrend; }
    
    public String getActualTrend() { return actualTrend; }
    public void setActualTrend(String actualTrend) { this.actualTrend = actualTrend; }
    
    public Boolean getIsPredictionCorrect() { return isPredictionCorrect; }
    public void setIsPredictionCorrect(Boolean isPredictionCorrect) { this.isPredictionCorrect = isPredictionCorrect; }
    
    public Double getReward() { return reward; }
    public void setReward(Double reward) { this.reward = reward; }
    
    /**
     * 获取格式化的窗口开始时间
     */
    public String getWindowStartFormatted() {
        if (windowStart == null) return "未知时间";
        return windowStart.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }
    
    /**
     * 获取格式化的窗口结束时间
     */
    public String getWindowEndFormatted() {
        if (windowEnd == null) return "未知时间";
        return windowEnd.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }
    
    /**
     * 获取委托数量（兼容性方法）
     */
    public Integer getOrderCount() {
        return totalOrderCount;
    }
    
    /**
     * 获取成交数量（兼容性方法）
     */
    public Integer getTradeCount() {
        return totalTradeCount;
    }
    
    /**
     * 获取总委托量（兼容性方法）
     */
    public Integer getTotalOrderVolume() {
        return totalOrderCount; // 简化处理，实际应该是委托量而不是委托数
    }
    
    /**
     * 获取买卖委托比例
     */
    public Double getBuySellRatio() {
        if (sellOrderRatio == null || sellOrderRatio == 0) return 1.0;
        return (buyOrderRatio != null ? buyOrderRatio : 0.0) / sellOrderRatio;
    }
    
    /**
     * 获取委托量标准差（兼容性方法）
     */
    public Double getOrderVolumeStdDev() {
        return orderVolumeVolatility;
    }
    
    /**
     * 获取平均委托成交时延（兼容性方法）
     */
    public Double getAvgOrderTradeDelay() {
        return avgOrderTradeLatency;
    }
    
    /**
     * 获取特征向量（用于机器学习）
     */
    public double[] getFeatureVector() {
        return new double[]{
            totalOrderCount != null ? totalOrderCount : 0.0,
            buyOrderRatio != null ? buyOrderRatio : 0.0,
            sellOrderRatio != null ? sellOrderRatio : 0.0,
            avgOrderPrice != null ? avgOrderPrice : 0.0,
            orderVolumeVolatility != null ? orderVolumeVolatility : 0.0,
            totalTradeCount != null ? totalTradeCount : 0.0,
            totalTradeVolume != null ? totalTradeVolume : 0.0,
            totalTradeAmount != null ? totalTradeAmount : 0.0,
            avgTradePrice != null ? avgTradePrice : 0.0,
            orderFillRate != null ? orderFillRate : 0.0,
            priceSlippage != null ? priceSlippage : 0.0,
            avgOrderTradeLatency != null ? avgOrderTradeLatency : 0.0
        };
    }
    
    /**
     * 计算实际趋势（基于价格变化）
     */
    public void calculateActualTrend(double previousPrice) {
        if (avgTradePrice == null || previousPrice == 0) {
            this.actualTrend = "FLAT";
            return;
        }
        
        double priceChange = (avgTradePrice - previousPrice) / previousPrice;
        if (priceChange > 0.001) {  // 0.1% 阈值
            this.actualTrend = "UP";
        } else if (priceChange < -0.001) {
            this.actualTrend = "DOWN";
        } else {
            this.actualTrend = "FLAT";
        }
    }
    
    /**
     * 验证预测并计算奖励
     */
    public void validatePrediction() {
        if (predictedTrend == null || actualTrend == null) {
            this.isPredictionCorrect = false;
            this.reward = 0.0;
            return;
        }
        
        this.isPredictionCorrect = predictedTrend.equals(actualTrend);
        this.reward = isPredictionCorrect ? 1.0 : -1.0;
    }
    
    @Override
    public String toString() {
        return String.format("WindowFeatures{symbol='%s', window=%s~%s, " +
                           "orders=%d, trades=%d, fillRate=%.2f%%, " +
                           "predicted=%s, actual=%s, correct=%s, reward=%.1f}",
                           symbol, 
                           windowStart.toString().substring(11, 19),
                           windowEnd.toString().substring(11, 19),
                           totalOrderCount, totalTradeCount, 
                           orderFillRate * 100,
                           predictedTrend, actualTrend, isPredictionCorrect, reward);
    }
}
