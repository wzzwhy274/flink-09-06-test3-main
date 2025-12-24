package com.quant.trading;

import com.quant.trading.model.WindowFeatures;
import java.time.LocalDateTime;

/**
 * 测试运行器 - 用于验证日志输出格式
 */
public class TestRunner {
    
    public static void main(String[] args) {
        System.out.println("开始测试日志输出格式...");
        
        // 创建测试特征数据
        WindowFeatures features = createTestFeatures();
        
        // 模拟预测过程
        simulatePrediction(features);
        
        System.out.println("测试完成！");
    }
    
    /**
     * 创建测试特征数据
     */
    private static WindowFeatures createTestFeatures() {
        LocalDateTime start = LocalDateTime.of(2025, 12, 21, 9, 30, 0);
        LocalDateTime end = LocalDateTime.of(2025, 12, 21, 9, 31, 0);
        
        WindowFeatures features = new WindowFeatures("600000.SH", start, end);
        
        // 设置窗口特征
        features.setTotalOrderCount(55);
        features.setTotalTradeCount(88);
        features.setBuyOrderRatio(0.55);
        features.setSellOrderRatio(0.45);
        features.setAvgOrderPrice(10.5);
        features.setOrderVolumeVolatility(0.02);
        features.setTotalTradeVolume(500);
        features.setTotalTradeAmount(5250.0);
        features.setAvgTradePrice(10.5);
        features.setOrderFillRate(0.42);
        features.setPriceSlippage(0.0);
        features.setAvgOrderTradeLatency(1.2);
        
        // 设置预测结果
        features.setPredictedTrend("UP");
        features.setActualTrend("FLAT");
        features.setIsPredictionCorrect(false);
        features.setReward(-1.0);
        
        return features;
    }
    
    /**
     * 模拟预测过程并输出日志
     */
    private static void simulatePrediction(WindowFeatures features) {
        // 模拟详细日志输出
        printDetailedLog(features, 0);
    }
    
    /**
     * 打印详细日志
     */
    private static void printDetailedLog(WindowFeatures features, int predictedAction) {
        StringBuilder log = new StringBuilder();
        log.append("\n========================================\n");
        
        // 窗口时间
        log.append("【窗口时间】start=").append(features.getWindowStartFormatted())
           .append(", end=").append(features.getWindowEndFormatted()).append("\n");
        
        // 数据统计
        log.append("【数据统计】委托数 = ").append(features.getOrderCount())
           .append(", 成交数 = ").append(features.getTradeCount()).append("\n");
        
        // 股票代码
        log.append("【股票代码】exchangeCode=").append(features.getSymbol()).append("\n");
        
        // 窗口特征
        log.append("【窗口特征】")
           .append("总委托数 = ").append(features.getTotalOrderVolume())
           .append(", 买/卖委托比例 = ").append(String.format("%.2f", features.getBuySellRatio()))
           .append(", 平均委托价格 = ").append(String.format("%.1f", features.getAvgOrderPrice()))
           .append(", 委托量波动率 = ").append(String.format("%.2f", features.getOrderVolumeStdDev()))
           .append(", 总成交量 = ").append(features.getTotalTradeVolume())
           .append(", 总成交金额 = ").append(String.format("%.0f", features.getTotalTradeAmount()))
           .append(", 平均成交价格 = ").append(String.format("%.1f", features.getAvgTradePrice()))
           .append(", 成交笔数 = ").append(features.getTradeCount())
           .append(", 委托成交率 = ").append(String.format("%.2f", features.getOrderFillRate()))
           .append(", 价格滑点 = ").append(String.format("%.1f", features.getPriceSlippage()))
           .append(", 委托-成交时延 = ").append(String.format("%.1f", features.getAvgOrderTradeDelay())).append("s\n");
        
        // Q表特征状态（模拟）
        double[] featureVector = features.getFeatureVector();
        int[] bins = {Math.min((int)(Math.abs(featureVector[0]) * 2), 9), 
                      Math.min((int)(Math.abs(featureVector[1]) * 2), 9)};
        double[] qValues = {0.125, -0.032, 0.087}; // 模拟Q值
        log.append("【Q表状态】")
           .append("特征分箱 = [").append(bins[0]).append(",").append(bins[1]).append("]")
           .append(", Q值 = [UP:").append(String.format("%.3f", qValues[0]))
           .append(", DOWN:").append(String.format("%.3f", qValues[1]))
           .append(", FLAT:").append(String.format("%.3f", qValues[2])).append("]")
           .append(", 历史窗口数 = 3\n");
        
        // 预测结果
        log.append("【预测结果】")
           .append("动作 = ").append(predictedAction)
           .append(", 趋势 = ").append(features.getPredictedTrend()).append("\n");
        
        // 预测验证
        if (features.getActualTrend() != null) {
            log.append("【预测验证】")
               .append("实际趋势 = ").append(features.getActualTrend())
               .append(", 预测正确 = ").append(features.getIsPredictionCorrect())
               .append(", 奖励 = ").append(features.getIsPredictionCorrect() ? "1.0" : "-1.0").append("\n");
        }
        
        log.append("========================================");
        
        System.out.println(log.toString());
    }
}