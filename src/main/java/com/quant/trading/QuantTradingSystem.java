package com.quant.trading;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.datasource.KafkaDataSource;
import com.quant.trading.datasource.SimulationDataGenerator;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import com.quant.trading.model.WindowFeatures;
import com.quant.trading.processor.FeatureExtractor;
import com.quant.trading.processor.QLearningPredictor;
import com.quant.trading.processor.TradingWatermarkStrategy;
import com.quant.trading.storage.OfflineStorageManager;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * 量化交易流处理系统主程序
 * 支持模拟数据和Kafka两种数据源，实现特征提取、Q-learning预测和离线存储
 */
public class QuantTradingSystem {
    
    public static void main(String[] args) throws Exception {
        // 创建配置
        TradingConfig config = createConfig(args);
        
        // 创建流执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getParallelism());
        
        // 启用检查点
        env.enableCheckpointing(config.getCheckpointInterval());
        
        // 创建数据流
        DataStream<OrderRequest> orderStream = createOrderStream(env, config);
        DataStream<TradeExecution> tradeStream = createTradeStream(env, config);
        
        // 数据预处理：过滤和映射
        DataStream<OrderRequest> processedOrderStream = preprocessOrderStream(orderStream, config);
        DataStream<TradeExecution> processedTradeStream = preprocessTradeStream(tradeStream, config);
        
        // 特征提取：使用CoGroup算子合并两流
        DataStream<WindowFeatures> featuresStream = extractFeatures(processedOrderStream, processedTradeStream, config);
        
        // Q-learning预测
        DataStream<WindowFeatures> predictionStream = applyQLearningPrediction(featuresStream, config);
        
        // 输出预测结果
        predictionStream.print("预测结果");
        
        // 离线存储
        predictionStream.addSink(new OfflineStorageManager(config));
        
        // 执行作业
        System.out.println("启动量化交易流处理系统...");
        System.out.println("配置信息: " + config);
        System.out.println("数据源类型: " + config.getDataSourceType());
        System.out.println("窗口大小: " + config.getWindowSizeSeconds() + "秒");
        
        if (config.getDataSourceType() == TradingConfig.DataSourceType.KAFKA) {
            System.out.println("监控模式: 处理所有接收到的股票数据");
        } else {
            System.out.println("监控股票: " + String.join(", ", config.getSymbols()));
        }
        
        env.execute("QuantTradingSystem");
    }
    
    /**
     * 创建配置
     */
    private static TradingConfig createConfig(String[] args) {
        TradingConfig config;
        
        if (args.length > 0 && "kafka".equalsIgnoreCase(args[0])) {
            // Kafka模式
            String bootstrapServers = args.length > 1 ? args[1] : "localhost:9092";
            config = TradingConfig.createKafkaConfig(bootstrapServers);
            System.out.println("使用Kafka数据源: " + bootstrapServers);
        } else {
            // 模拟数据模式（默认）
            config = TradingConfig.createDefaultConfig();
            System.out.println("使用模拟数据源");
        }
        
        // 验证配置
        if (!config.isValid()) {
            throw new IllegalArgumentException("配置无效: " + config);
        }
        
        return config;
    }
    
    /**
     * 创建委托流
     */
    private static DataStream<OrderRequest> createOrderStream(StreamExecutionEnvironment env, TradingConfig config) {
        if (config.getDataSourceType() == TradingConfig.DataSourceType.KAFKA) {
            return KafkaDataSource.createOrderStream(env, config);
        } else {
            return env.addSource(new SimulationDataGenerator(config))
                     .name("模拟委托流")
                     .filter(new FilterFunction<Object>() {
                         @Override
                         public boolean filter(Object value) throws Exception {
                             return value instanceof OrderRequest;
                         }
                     })
                     .map(new MapFunction<Object, OrderRequest>() {
                         @Override
                         public OrderRequest map(Object value) throws Exception {
                             return (OrderRequest) value;
                         }
                     })
                     .name("委托流过滤");
        }
    }
    
    /**
     * 创建订单流
     */
    private static DataStream<TradeExecution> createTradeStream(StreamExecutionEnvironment env, TradingConfig config) {
        if (config.getDataSourceType() == TradingConfig.DataSourceType.KAFKA) {
            return KafkaDataSource.createTradeStream(env, config);
        } else {
            return env.addSource(new SimulationDataGenerator(config))
                     .name("模拟订单流")
                     .filter(new FilterFunction<Object>() {
                         @Override
                         public boolean filter(Object value) throws Exception {
                             return value instanceof TradeExecution;
                         }
                     })
                     .map(new MapFunction<Object, TradeExecution>() {
                         @Override
                         public TradeExecution map(Object value) throws Exception {
                             return (TradeExecution) value;
                         }
                     })
                     .name("订单流过滤");
        }
    }
    
    /**
     * 预处理委托流
     */
    private static DataStream<OrderRequest> preprocessOrderStream(DataStream<OrderRequest> orderStream, TradingConfig config) {
        return orderStream
                .filter(new FilterFunction<OrderRequest>() {
                    @Override
                    public boolean filter(OrderRequest order) throws Exception {
                        return order != null && 
                               order.getOrderCode() != null && 
                               order.getOrderPrice() != null && 
                               order.getOrderQuantity() != null &&
                               order.getOrderPrice() > 0 && 
                               order.getOrderQuantity() > 0;
                    }
                })
                .assignTimestampsAndWatermarks(TradingWatermarkStrategy.forOrderStream(config))
                .name("委托流数据验证和时间提取");
    }
    
    /**
     * 预处理订单流
     */
    private static DataStream<TradeExecution> preprocessTradeStream(DataStream<TradeExecution> tradeStream, TradingConfig config) {
        return tradeStream
                .filter(new FilterFunction<TradeExecution>() {
                    @Override
                    public boolean filter(TradeExecution trade) throws Exception {
                        return trade != null && 
                               trade.getOrderCode() != null && 
                               trade.getTradePrice() != null && 
                               trade.getTradeVolume() != null &&
                               trade.getTradePrice() > 0 && 
                               trade.getTradeVolume() > 0;
                    }
                })
                .assignTimestampsAndWatermarks(TradingWatermarkStrategy.forTradeStream(config))
                .name("订单流数据验证和时间提取");
    }
    
    /**
     * 特征提取
     */
    private static DataStream<WindowFeatures> extractFeatures(DataStream<OrderRequest> orderStream, 
                                                            DataStream<TradeExecution> tradeStream, 
                                                            TradingConfig config) {
        if (config.getDataSourceType() == TradingConfig.DataSourceType.KAFKA) {
            // Kafka模式：使用exchangeCode作为分组键
            return orderStream
                    .coGroup(tradeStream)
                    .where(OrderRequest::getExchangeCode)
                    .equalTo(TradeExecution::getExchangeCode)
                    .window(TumblingEventTimeWindows.of(Time.seconds(config.getWindowSizeSeconds())))
                    .apply(new FeatureExtractor());
        } else {
            // 模拟模式：使用orderCode作为分组键
            return orderStream
                    .coGroup(tradeStream)
                    .where(OrderRequest::getOrderCode)
                    .equalTo(TradeExecution::getOrderCode)
                    .window(TumblingEventTimeWindows.of(Time.seconds(config.getWindowSizeSeconds())))
                    .apply(new FeatureExtractor());
        }
    }
    
    /**
     * 应用Q-learning预测
     */
    private static DataStream<WindowFeatures> applyQLearningPrediction(DataStream<WindowFeatures> featuresStream, 
                                                                      TradingConfig config) {
        return featuresStream
                .keyBy(WindowFeatures::getSymbol)
                .process(new QLearningPredictor(config))
                .name("Q-learning预测");
    }
}
