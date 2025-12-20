package com.quant.trading.processor;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import org.apache.flink.api.common.eventtime.*;

import java.time.Duration;

/**
 * 水位线策略类
 * 处理乱序数据，支持事件时间窗口
 */
public class TradingWatermarkStrategy {
    
    /**
     * 为委托流创建水位线策略
     */
    public static WatermarkStrategy<OrderRequest> forOrderStream() {
        return forOrderStream(TradingConfig.createDefaultConfig());
    }
    
    /**
     * 为委托流创建水位线策略（使用配置）
     * 使用单调递增水位线策略，适合处理历史数据
     */
    public static WatermarkStrategy<OrderRequest> forOrderStream(TradingConfig config) {
        Duration maxOutOfOrder = Duration.ofSeconds(config.getMaxOutOfOrdernessSeconds());
        Duration idleTimeout = Duration.ofSeconds(config.getIdleTimeoutSeconds());
        
        return WatermarkStrategy
            .<OrderRequest>forBoundedOutOfOrderness(maxOutOfOrder)
            .withTimestampAssigner(new SerializableTimestampAssigner<OrderRequest>() {
                @Override
                public long extractTimestamp(OrderRequest order, long recordTimestamp) {
                    long eventTime = order.getEventTimestamp();
                    // 调试输出
                    // System.out.println("委托流事件时间: " + eventTime + ", rawDate=" + order.getRawDate() + ", rawTime=" + order.getRawTime());
                    return eventTime;
                }
            })
            .withIdleness(idleTimeout);
    }
    
    /**
     * 为订单流创建水位线策略
     */
    public static WatermarkStrategy<TradeExecution> forTradeStream() {
        return forTradeStream(TradingConfig.createDefaultConfig());
    }
    
    /**
     * 为订单流创建水位线策略（使用配置）
     * 使用单调递增水位线策略，适合处理历史数据
     */
    public static WatermarkStrategy<TradeExecution> forTradeStream(TradingConfig config) {
        Duration maxOutOfOrder = Duration.ofSeconds(config.getMaxOutOfOrdernessSeconds());
        Duration idleTimeout = Duration.ofSeconds(config.getIdleTimeoutSeconds());
        
        return WatermarkStrategy
            .<TradeExecution>forBoundedOutOfOrderness(maxOutOfOrder)
            .withTimestampAssigner(new SerializableTimestampAssigner<TradeExecution>() {
                @Override
                public long extractTimestamp(TradeExecution trade, long recordTimestamp) {
                    long eventTime = trade.getEventTimestamp();
                    // 调试输出
                    // System.out.println("成交流事件时间: " + eventTime + ", rawDate=" + trade.getRawDate() + ", rawTime=" + trade.getRawTime());
                    return eventTime;
                }
            })
            .withIdleness(idleTimeout);
    }
}