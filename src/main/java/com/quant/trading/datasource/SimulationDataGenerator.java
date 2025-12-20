package com.quant.trading.datasource;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;

/**
 * 模拟数据生成器
 * 生成委托流和订单流的测试数据
 */
public class SimulationDataGenerator extends RichSourceFunction<Object> {
    private static final long serialVersionUID = 1L;
    
    private final TradingConfig config;
    private final Random random = new Random();
    private volatile boolean isRunning = true;
    
    // 价格跟踪（用于生成合理的价格序列）
    private final double[] currentPrices;
    private final int[] orderCounters;
    private final int[] tradeCounters;
    
    public SimulationDataGenerator(TradingConfig config) {
        this.config = config;
        this.currentPrices = new double[config.getSymbols().length];
        this.orderCounters = new int[config.getSymbols().length];
        this.tradeCounters = new int[config.getSymbols().length];
        
        // 初始化价格
        for (int i = 0; i < currentPrices.length; i++) {
            currentPrices[i] = config.getBasePrice() * (0.8 + random.nextDouble() * 0.4);
        }
    }
    
    @Override
    public void run(SourceContext<Object> ctx) throws Exception {
        long lastEmitTime = System.currentTimeMillis();
        long emitInterval = 1000L / config.getSimulationDataRate(); // 毫秒间隔
        
        while (isRunning) {
            long currentTime = System.currentTimeMillis();
            
            if (currentTime - lastEmitTime >= emitInterval) {
                // 随机选择生成委托流或订单流
                if (random.nextBoolean()) {
                    OrderRequest order = generateOrderRequest();
                    ctx.collect(order);
                } else {
                    TradeExecution trade = generateTradeExecution();
                    ctx.collect(trade);
                }
                
                lastEmitTime = currentTime;
            }
            
            // 发送水印
            ctx.emitWatermark(new Watermark(currentTime));
            
            // 短暂休眠避免CPU占用过高
            Thread.sleep(1);
        }
    }
    
    @Override
    public void cancel() {
        isRunning = false;
    }
    
    /**
     * 生成委托流数据
     */
    private OrderRequest generateOrderRequest() {
        int symbolIndex = random.nextInt(config.getSymbols().length);
        String symbol = config.getSymbols()[symbolIndex];
        orderCounters[symbolIndex]++;
        
        // 生成合理的价格（基于当前价格小幅波动）
        double priceChange = (random.nextGaussian() * config.getPriceVolatility());
        currentPrices[symbolIndex] = Math.max(0.01, currentPrices[symbolIndex] * (1 + priceChange));
        
        // 生成委托数据
        String exchangeCode = "SZ"; // 深圳交易所
        String rawDate = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String rawTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmssSSS"));
        String orderId = String.format("ORD_%s_%06d", symbol, orderCounters[symbolIndex]);
        String exchangeOrderId = String.format("EX_%s_%d", orderId, System.currentTimeMillis());
        
        // 随机选择订单类型
        String orderType = random.nextBoolean() ? "BUY" : "SELL";
        
        // 生成委托价格（在合理范围内）
        double orderPrice = currentPrices[symbolIndex] * (0.99 + random.nextDouble() * 0.02);
        
        // 生成委托数量
        int orderQuantity = config.getMinOrderQuantity() + 
                           random.nextInt(config.getMaxOrderQuantity() - config.getMinOrderQuantity() + 1);
        
        return new OrderRequest(exchangeCode, rawDate, rawTime, orderId, exchangeOrderId,
                              orderType, symbol, orderPrice, orderQuantity);
    }
    
    /**
     * 生成订单流数据
     */
    private TradeExecution generateTradeExecution() {
        int symbolIndex = random.nextInt(config.getSymbols().length);
        String symbol = config.getSymbols()[symbolIndex];
        tradeCounters[symbolIndex]++;
        
        // 生成成交数据
        String exchangeCode = "SZ";
        String rawDate = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String rawTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmssSSS"));
        String tradeId = String.format("TRD_%s_%06d", symbol, tradeCounters[symbolIndex]);
        String tradeCode = symbol;
        
        // 随机选择买卖方向
        String bsFlag = random.nextBoolean() ? "BUY" : "SELL";
        
        // 生成成交价格（基于当前价格）
        double tradePrice = currentPrices[symbolIndex] * (0.999 + random.nextDouble() * 0.002);
        
        // 生成成交数量（通常比委托数量小）
        int tradeVolume = config.getMinOrderQuantity() + 
                         random.nextInt((config.getMaxOrderQuantity() - config.getMinOrderQuantity()) / 2);
        
        // 生成关联的订单ID
        String askOrderId = String.format("ASK_%s_%d", symbol, System.currentTimeMillis() - random.nextInt(1000));
        String bidOrderId = String.format("BID_%s_%d", symbol, System.currentTimeMillis() - random.nextInt(1000));
        
        return new TradeExecution(exchangeCode, rawDate, rawTime, tradeId, tradeCode, symbol,
                                bsFlag, tradePrice, tradeVolume, askOrderId, bidOrderId);
    }
    
    /**
     * 获取当前价格（用于测试）
     */
    public double getCurrentPrice(String symbol) {
        for (int i = 0; i < config.getSymbols().length; i++) {
            if (config.getSymbols()[i].equals(symbol)) {
                return currentPrices[i];
            }
        }
        return config.getBasePrice();
    }
}
