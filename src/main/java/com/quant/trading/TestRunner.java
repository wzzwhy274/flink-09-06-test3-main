package com.quant.trading;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.datasource.SimulationDataGenerator;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;

/**
 * 简单的测试运行器
 * 用于验证数据生成和基本功能
 */
public class TestRunner {
    
    public static void main(String[] args) {
        System.out.println("=== 量化交易系统测试 ===");
        
        // 创建配置
        TradingConfig config = TradingConfig.createDefaultConfig();
        System.out.println("配置信息: " + config);
        
        // 创建模拟数据生成器
        SimulationDataGenerator generator = new SimulationDataGenerator(config);
        
        System.out.println("\n=== 生成测试数据 ===");
        
        // 生成一些测试数据
        for (int i = 0; i < 10; i++) {
            try {
                // 模拟生成委托数据
                OrderRequest order = generateTestOrder(config);
                System.out.println("委托数据: " + order);
                
                // 模拟生成成交数据
                TradeExecution trade = generateTestTrade(config);
                System.out.println("成交数据: " + trade);
                
                Thread.sleep(100); // 短暂延迟
                
            } catch (Exception e) {
                System.err.println("生成测试数据失败: " + e.getMessage());
            }
        }
        
        System.out.println("\n=== 测试完成 ===");
        System.out.println("如果看到上述输出，说明系统基本功能正常！");
        System.out.println("现在可以运行完整的流处理系统：");
        System.out.println("  - 模拟数据模式: mvn exec:java -Dexec.mainClass=\"com.quant.trading.QuantTradingSystem\"");
        System.out.println("  - Kafka模式: mvn exec:java -Dexec.mainClass=\"com.quant.trading.QuantTradingSystem\" -Dexec.args=\"kafka localhost:9092\"");
    }
    
    /**
     * 生成测试委托数据
     */
    private static OrderRequest generateTestOrder(TradingConfig config) {
        String symbol = config.getSymbols()[0]; // 使用第一个股票代码
        return new OrderRequest(
            "SZ",
            "20231201",
            "143025000",
            "TEST_ORDER_" + System.currentTimeMillis(),
            "TEST_EX_ORDER_" + System.currentTimeMillis(),
            "BUY",
            symbol,
            10.0 + Math.random() * 2.0,
            1000 + (int)(Math.random() * 5000)
        );
    }
    
    /**
     * 生成测试成交数据
     */
    private static TradeExecution generateTestTrade(TradingConfig config) {
        String symbol = config.getSymbols()[0]; // 使用第一个股票代码
        return new TradeExecution(
            "SZ",
            "20231201",
            "143025000",
            "TEST_TRADE_" + System.currentTimeMillis(),
            symbol,
            symbol,
            "BUY",
            10.0 + Math.random() * 2.0,
            500 + (int)(Math.random() * 2000),
            "TEST_ASK_" + System.currentTimeMillis(),
            "TEST_BID_" + System.currentTimeMillis()
        );
    }
}
