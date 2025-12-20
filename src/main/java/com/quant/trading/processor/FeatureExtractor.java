package com.quant.trading.processor;

import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import com.quant.trading.model.WindowFeatures;
import org.apache.flink.api.common.functions.CoGroupFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

/**
 * 特征提取器
 * 使用CoGroup算子在5秒滚动窗口内合并委托流和订单流，提取三类特征
 */
public class FeatureExtractor implements CoGroupFunction<OrderRequest, TradeExecution, WindowFeatures> {
    private static final long serialVersionUID = 1L;
    
    @Override
    public void coGroup(Iterable<OrderRequest> orders, Iterable<TradeExecution> trades, 
                       Collector<WindowFeatures> out) throws Exception {
        
        // 转换为列表以便多次遍历
        List<OrderRequest> orderList = new ArrayList<>();
        List<TradeExecution> tradeList = new ArrayList<>();
        
        for (OrderRequest order : orders) {
            orderList.add(order);
        }
        
        for (TradeExecution trade : trades) {
            tradeList.add(trade);
        }
        
        // 调试输出
        System.out.println("窗口触发: 委托数=" + orderList.size() + ", 成交数=" + tradeList.size());
        
        if (orderList.isEmpty() && tradeList.isEmpty()) {
            System.out.println("窗口为空，跳过");
            return;
        }
        
        // 确定股票代码
        String symbol = determineSymbol(orderList, tradeList);
        if (symbol == null) {
            System.out.println("无法确定股票代码，跳过");
            return;
        }
        
        System.out.println("处理股票: " + symbol);
        
        // 从数据中获取事件时间窗口
        LocalDateTime windowStart = determineWindowStart(orderList, tradeList);
        LocalDateTime windowEnd = determineWindowEnd(orderList, tradeList);
        
        System.out.println("窗口时间: " + windowStart + " ~ " + windowEnd);
        
        // 创建窗口特征对象，使用数据本身的事件时间
        WindowFeatures features = new WindowFeatures(symbol, windowStart, windowEnd);
        
        // 提取委托流特征
        extractOrderFeatures(orderList, features);
        
        // 提取订单流特征
        extractTradeFeatures(tradeList, features);
        
        // 计算关联特征
        calculateCorrelationFeatures(orderList, tradeList, features);
        
        out.collect(features);
    }
    
    /**
     * 确定窗口开始时间（从数据的事件时间中获取最小值）
     * 使用北京时间（UTC+8）
     */
    private LocalDateTime determineWindowStart(List<OrderRequest> orders, List<TradeExecution> trades) {
        long minTimestamp = Long.MAX_VALUE;
        
        for (OrderRequest order : orders) {
            long ts = order.getEventTimestamp();
            if (ts < minTimestamp) {
                minTimestamp = ts;
            }
        }
        
        for (TradeExecution trade : trades) {
            long ts = trade.getEventTimestamp();
            if (ts < minTimestamp) {
                minTimestamp = ts;
            }
        }
        
        if (minTimestamp == Long.MAX_VALUE) {
            return LocalDateTime.now();
        }
        
        // 使用北京时间（UTC+8）
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(minTimestamp), ZoneId.of("Asia/Shanghai"));
    }
    
    /**
     * 确定窗口结束时间（从数据的事件时间中获取最大值）
     * 使用北京时间（UTC+8）
     */
    private LocalDateTime determineWindowEnd(List<OrderRequest> orders, List<TradeExecution> trades) {
        long maxTimestamp = Long.MIN_VALUE;
        
        for (OrderRequest order : orders) {
            long ts = order.getEventTimestamp();
            if (ts > maxTimestamp) {
                maxTimestamp = ts;
            }
        }
        
        for (TradeExecution trade : trades) {
            long ts = trade.getEventTimestamp();
            if (ts > maxTimestamp) {
                maxTimestamp = ts;
            }
        }
        
        if (maxTimestamp == Long.MIN_VALUE) {
            return LocalDateTime.now();
        }
        
        // 使用北京时间（UTC+8）
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(maxTimestamp), ZoneId.of("Asia/Shanghai"));
    }
    
    /**
     * 确定股票代码
     * 优先使用exchangeCode（适用于Kafka模式），其次使用orderCode（适用于模拟模式）
     */
    private String determineSymbol(List<OrderRequest> orders, List<TradeExecution> trades) {
        // 优先从委托流获取exchangeCode
        if (!orders.isEmpty()) {
            OrderRequest firstOrder = orders.get(0);
            // 如果exchangeCode不为空且不是默认值，使用exchangeCode
            if (firstOrder.getExchangeCode() != null && 
                !firstOrder.getExchangeCode().isEmpty() && 
                !firstOrder.getExchangeCode().equals("SZ")) {
                return firstOrder.getExchangeCode();
            }
            // 否则使用orderCode
            return firstOrder.getOrderCode();
        }
        
        // 从成交流获取exchangeCode
        if (!trades.isEmpty()) {
            TradeExecution firstTrade = trades.get(0);
            // 如果exchangeCode不为空且不是默认值，使用exchangeCode
            if (firstTrade.getExchangeCode() != null && 
                !firstTrade.getExchangeCode().isEmpty() && 
                !firstTrade.getExchangeCode().equals("SZ")) {
                return firstTrade.getExchangeCode();
            }
            // 否则使用orderCode
            return firstTrade.getOrderCode();
        }
        
        return null;
    }
    
    /**
     * 提取委托流特征
     */
    private void extractOrderFeatures(List<OrderRequest> orders, WindowFeatures features) {
        if (orders.isEmpty()) {
            features.setTotalOrderCount(0);
            features.setBuyOrderRatio(0.0);
            features.setSellOrderRatio(0.0);
            features.setAvgOrderPrice(0.0);
            features.setOrderVolumeVolatility(0.0);
            return;
        }
        
        int totalOrders = orders.size();
        int buyOrders = 0;
        int sellOrders = 0;
        double totalOrderAmount = 0.0;
        double totalOrderVolume = 0.0;
        List<Double> orderVolumes = new ArrayList<>();
        
        for (OrderRequest order : orders) {
            if (order.isBuyOrder()) {
                buyOrders++;
            } else if (order.isSellOrder()) {
                sellOrders++;
            }
            
            totalOrderAmount += order.getTotalAmount();
            totalOrderVolume += order.getOrderQuantity();
            orderVolumes.add((double) order.getOrderQuantity());
        }
        
        // 设置委托流特征
        features.setTotalOrderCount(totalOrders);
        features.setBuyOrderRatio((double) buyOrders / totalOrders);
        features.setSellOrderRatio((double) sellOrders / totalOrders);
        features.setAvgOrderPrice(totalOrderAmount / totalOrderVolume);
        features.setOrderVolumeVolatility(calculateVolatility(orderVolumes));
    }
    
    /**
     * 提取订单流特征
     */
    private void extractTradeFeatures(List<TradeExecution> trades, WindowFeatures features) {
        if (trades.isEmpty()) {
            features.setTotalTradeCount(0);
            features.setTotalTradeVolume(0);
            features.setTotalTradeAmount(0.0);
            features.setAvgTradePrice(0.0);
            return;
        }
        
        int totalTrades = trades.size();
        int totalVolume = 0;
        double totalAmount = 0.0;
        
        for (TradeExecution trade : trades) {
            totalVolume += trade.getTradeVolume();
            totalAmount += trade.getTradeAmount();
        }
        
        // 设置订单流特征
        features.setTotalTradeCount(totalTrades);
        features.setTotalTradeVolume(totalVolume);
        features.setTotalTradeAmount(totalAmount);
        features.setAvgTradePrice(totalAmount / totalVolume);
    }
    
    /**
     * 计算关联特征
     */
    private void calculateCorrelationFeatures(List<OrderRequest> orders, List<TradeExecution> trades, 
                                            WindowFeatures features) {
        // 委托成交率 = 成交笔数 / 委托笔数
        double fillRate = orders.isEmpty() ? 0.0 : (double) trades.size() / orders.size();
        features.setOrderFillRate(Math.min(fillRate, 1.0)); // 限制在0-1之间
        
        // 价格滑点 = 成交均价 - 委托均价
        double priceSlippage = 0.0;
        if (features.getAvgTradePrice() > 0 && features.getAvgOrderPrice() > 0) {
            priceSlippage = features.getAvgTradePrice() - features.getAvgOrderPrice();
        }
        features.setPriceSlippage(priceSlippage);
        
        // 平均委托成交时延（简化计算）
        double avgLatency = calculateAverageLatency(orders, trades);
        features.setAvgOrderTradeLatency(avgLatency);
    }
    
    /**
     * 计算平均委托成交时延
     */
    private double calculateAverageLatency(List<OrderRequest> orders, List<TradeExecution> trades) {
        if (orders.isEmpty() || trades.isEmpty()) {
            return 0.0;
        }
        
        // 简化实现：计算订单和成交的平均时间差
        long totalLatency = 0;
        int matchedPairs = 0;
        
        for (OrderRequest order : orders) {
            for (TradeExecution trade : trades) {
                if (order.getOrderCode().equals(trade.getOrderCode())) {
                    long latency = trade.getTimestamp().toEpochSecond(ZoneOffset.UTC) - 
                                  order.getTimestamp().toEpochSecond(ZoneOffset.UTC);
                    if (latency > 0) {
                        totalLatency += latency;
                        matchedPairs++;
                    }
                }
            }
        }
        
        return matchedPairs > 0 ? (double) totalLatency / matchedPairs : 0.0;
    }
    
    /**
     * 计算波动率（标准差）
     */
    private double calculateVolatility(List<Double> values) {
        if (values.size() <= 1) {
            return 0.0;
        }
        
        // 计算均值
        double mean = values.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        
        // 计算方差
        double variance = values.stream()
            .mapToDouble(value -> Math.pow(value - mean, 2))
            .average()
            .orElse(0.0);
        
        // 返回标准差
        return Math.sqrt(variance);
    }
}
