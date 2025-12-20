package com.quant.trading.config;

import java.io.Serializable;

/**
 * 量化交易系统配置类
 * 支持本地调试和Kafka接入的配置切换
 */
public class TradingConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    
    // 数据源配置
    public enum DataSourceType {
        SIMULATION,  // 模拟数据
        KAFKA        // Kafka数据源
    }
    
    private DataSourceType dataSourceType = DataSourceType.SIMULATION;
    
    // Kafka配置
    private String kafkaBootstrapServers = "192.168.56.151:9092";
    private String orderTopic = "dbc_flow";
    private String tradeTopic = "dbd_flow";
    private String consumerGroupId = "quant-trading-group";
    
    // 流处理配置
    private long windowSizeSeconds = 5;           // 窗口大小（秒）
    private int maxHistoryWindows = 10;           // 最大历史窗口数
    private String[] symbols = {"000001", "000002", "600000"}; // 股票代码列表
    
    // 事件时间配置
    private long maxOutOfOrdernessSeconds = 10;   // 最大乱序时间（秒）
    private long idleTimeoutSeconds = 30;         // 空闲超时时间（秒）- 增加以确保窗口能触发
    
    // 存储配置
    private String rawDataPath = "./offline/raw"; // 原始数据存储路径
    private String sqliteDbPath = "./offline/features.db"; // SQLite数据库路径
    
    // 模拟数据配置
    private int simulationDataRate = 100;         // 模拟数据生成速率（条/秒）
    private double basePrice = 10.0;              // 基础价格
    private double priceVolatility = 0.02;        // 价格波动率
    private int minOrderQuantity = 100;           // 最小委托数量
    private int maxOrderQuantity = 10000;         // 最大委托数量
    
    // Q-learning配置
    private double learningRate = 0.1;            // 学习率
    private double discountFactor = 0.9;          // 折扣因子
    private double epsilon = 0.1;                 // 探索率
    
    // 系统配置
    private int parallelism = 1;                  // 并行度
    private long checkpointInterval = 60000;      // 检查点间隔（毫秒）
    
    public TradingConfig() {}
    
    // Getters and Setters
    public DataSourceType getDataSourceType() { return dataSourceType; }
    public void setDataSourceType(DataSourceType dataSourceType) { this.dataSourceType = dataSourceType; }
    
    public String getKafkaBootstrapServers() { return kafkaBootstrapServers; }
    public void setKafkaBootstrapServers(String kafkaBootstrapServers) { this.kafkaBootstrapServers = kafkaBootstrapServers; }
    
    public String getOrderTopic() { return orderTopic; }
    public void setOrderTopic(String orderTopic) { this.orderTopic = orderTopic; }
    
    public String getTradeTopic() { return tradeTopic; }
    public void setTradeTopic(String tradeTopic) { this.tradeTopic = tradeTopic; }
    
    public String getConsumerGroupId() { return consumerGroupId; }
    public void setConsumerGroupId(String consumerGroupId) { this.consumerGroupId = consumerGroupId; }
    
    public long getWindowSizeSeconds() { return windowSizeSeconds; }
    public void setWindowSizeSeconds(long windowSizeSeconds) { this.windowSizeSeconds = windowSizeSeconds; }
    
    public int getMaxHistoryWindows() { return maxHistoryWindows; }
    public void setMaxHistoryWindows(int maxHistoryWindows) { this.maxHistoryWindows = maxHistoryWindows; }
    
    public String[] getSymbols() { return symbols; }
    public void setSymbols(String[] symbols) { this.symbols = symbols; }
    
    public String getRawDataPath() { return rawDataPath; }
    public void setRawDataPath(String rawDataPath) { this.rawDataPath = rawDataPath; }
    
    public String getSqliteDbPath() { return sqliteDbPath; }
    public void setSqliteDbPath(String sqliteDbPath) { this.sqliteDbPath = sqliteDbPath; }
    
    public int getSimulationDataRate() { return simulationDataRate; }
    public void setSimulationDataRate(int simulationDataRate) { this.simulationDataRate = simulationDataRate; }
    
    public double getBasePrice() { return basePrice; }
    public void setBasePrice(double basePrice) { this.basePrice = basePrice; }
    
    public double getPriceVolatility() { return priceVolatility; }
    public void setPriceVolatility(double priceVolatility) { this.priceVolatility = priceVolatility; }
    
    public int getMinOrderQuantity() { return minOrderQuantity; }
    public void setMinOrderQuantity(int minOrderQuantity) { this.minOrderQuantity = minOrderQuantity; }
    
    public int getMaxOrderQuantity() { return maxOrderQuantity; }
    public void setMaxOrderQuantity(int maxOrderQuantity) { this.maxOrderQuantity = maxOrderQuantity; }
    
    public double getLearningRate() { return learningRate; }
    public void setLearningRate(double learningRate) { this.learningRate = learningRate; }
    
    public double getDiscountFactor() { return discountFactor; }
    public void setDiscountFactor(double discountFactor) { this.discountFactor = discountFactor; }
    
    public double getEpsilon() { return epsilon; }
    public void setEpsilon(double epsilon) { this.epsilon = epsilon; }
    
    public int getParallelism() { return parallelism; }
    public void setParallelism(int parallelism) { this.parallelism = parallelism; }
    
    public long getCheckpointInterval() { return checkpointInterval; }
    public void setCheckpointInterval(long checkpointInterval) { this.checkpointInterval = checkpointInterval; }
    
    public long getMaxOutOfOrdernessSeconds() { return maxOutOfOrdernessSeconds; }
    public void setMaxOutOfOrdernessSeconds(long maxOutOfOrdernessSeconds) { this.maxOutOfOrdernessSeconds = maxOutOfOrdernessSeconds; }
    
    public long getIdleTimeoutSeconds() { return idleTimeoutSeconds; }
    public void setIdleTimeoutSeconds(long idleTimeoutSeconds) { this.idleTimeoutSeconds = idleTimeoutSeconds; }
    
    /**
     * 创建默认配置（模拟数据模式）
     */
    public static TradingConfig createDefaultConfig() {
        return new TradingConfig();
    }
    
    /**
     * 创建Kafka配置
     */
    public static TradingConfig createKafkaConfig(String bootstrapServers) {
        TradingConfig config = new TradingConfig();
        config.setDataSourceType(DataSourceType.KAFKA);
        config.setKafkaBootstrapServers(bootstrapServers);
        // Kafka模式下不限制特定股票代码，处理所有接收到的数据
        config.setSymbols(new String[]{}); // 空数组表示处理所有股票
        return config;
    }
    
    /**
     * 验证配置有效性
     */
    public boolean isValid() {
        if (windowSizeSeconds <= 0) return false;
        if (maxHistoryWindows <= 0) return false;
        
        // 对于模拟数据模式，symbols不能为空
        // 对于Kafka模式，允许空symbols（处理所有股票）
        if (dataSourceType == DataSourceType.SIMULATION) {
            if (symbols == null || symbols.length == 0) return false;
        } else if (dataSourceType == DataSourceType.KAFKA) {
            if (kafkaBootstrapServers == null || kafkaBootstrapServers.trim().isEmpty()) return false;
            // Kafka模式下symbols可以为空
        }
        
        return true;
    }
    
    @Override
    public String toString() {
        return String.format("TradingConfig{dataSource=%s, windowSize=%ds, symbols=%d, " +
                           "kafka=%s, storage=%s}",
                           dataSourceType, windowSizeSeconds, symbols.length,
                           kafkaBootstrapServers, rawDataPath);
    }
}
