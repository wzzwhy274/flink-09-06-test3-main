package com.quant.trading.datasource;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
import org.apache.kafka.clients.consumer.ConsumerConfig;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Kafka数据源管理类
 * 负责从Kafka读取委托流和订单流数据
 */
public class KafkaDataSource {
    
    /**
     * 创建委托流Kafka消费者
     */
    public static DataStream<OrderRequest> createOrderStream(StreamExecutionEnvironment env, TradingConfig config) {
        Properties properties = createKafkaProperties(config);
        
        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
            config.getOrderTopic(),
            new SimpleStringSchema(),
            properties
        );
        
        return env.addSource(kafkaConsumer)
                  .name("Kafka Order Source")
                  .map(json -> parseOrderRequest(json))
                  .name("Parse Order Request");
    }
    
    /**
     * 创建订单流Kafka消费者
     */
    public static DataStream<TradeExecution> createTradeStream(StreamExecutionEnvironment env, TradingConfig config) {
        Properties properties = createKafkaProperties(config);
        
        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
            config.getTradeTopic(),
            new SimpleStringSchema(),
            properties
        );
        
        return env.addSource(kafkaConsumer)
                  .name("Kafka Trade Source")
                  .map(json -> parseTradeExecution(json))
                  .name("Parse Trade Execution");
    }
    
    /**
     * 创建Kafka属性配置
     */
    private static Properties createKafkaProperties(TradingConfig config) {
        Properties properties = new Properties();
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getKafkaBootstrapServers());
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, config.getConsumerGroupId());
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        properties.setProperty(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        
        // 性能优化配置
        properties.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1024");
        properties.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "500");
        properties.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1000");
        
        return properties;
    }
    
    /**
     * 解析JSON字符串为OrderRequest对象
     */
    private static OrderRequest parseOrderRequest(String json) {
        try {
            // 使用正则表达式提取JSON字段值
            String exchangeCode = extractJsonValue(json, "exchangeCode");
            String rawDate = extractJsonValue(json, "rawdate");
            String rawTime = extractJsonValue(json, "rawtime");
            String orderId = extractJsonValue(json, "orderId");
            String exchangeOrderId = extractJsonValue(json, "exchangeOrderId");
            String orderType = extractJsonValue(json, "orderType");
            String orderCode = extractJsonValue(json, "orderCode");
            String orderPriceStr = extractJsonValue(json, "orderPrice");
            String orderQuantityStr = extractJsonValue(json, "orderQuantity");
            
            // 验证必要字段
            if (exchangeCode != null && rawDate != null && rawTime != null && 
                orderId != null && orderPriceStr != null && orderQuantityStr != null) {
                
                // 价格需要除以10000转换为实际价格（从分转为元）
                Double orderPrice = Double.parseDouble(orderPriceStr) / 10000.0;
                Integer orderQuantity = Integer.parseInt(orderQuantityStr);
                
                return new OrderRequest(
                    exchangeCode, 
                    rawDate, 
                    rawTime, 
                    orderId, 
                    exchangeOrderId != null ? exchangeOrderId : orderId,
                    orderType != null ? orderType : "BUY",
                    orderCode != null ? orderCode : exchangeCode,
                    orderPrice, 
                    orderQuantity
                );
            }
        } catch (Exception e) {
            System.err.println("解析OrderRequest失败: " + json + ", 错误: " + e.getMessage());
        }
        
        // 返回默认值
        return createDefaultOrderRequest();
    }
    
    /**
     * 解析JSON字符串为TradeExecution对象
     * 根据Python生产者的字段定义：["exchangeCode","rawdate","rawtime","tradeId","tradeCode","orderCode","bsFlag","tradePrice","tradeVolume","askOrderId","bidOrderId"]
     */
    private static TradeExecution parseTradeExecution(String json) {
        try {
            // 使用正则表达式提取JSON字段值，按照Python生产者的字段定义
            String exchangeCode = extractJsonValue(json, "exchangeCode");
            String rawDate = extractJsonValue(json, "rawdate");
            String rawTime = extractJsonValue(json, "rawtime");
            String tradeId = extractJsonValue(json, "tradeId");
            String tradeCode = extractJsonValue(json, "tradeCode");
            String orderCode = extractJsonValue(json, "orderCode");
            String bsFlag = extractJsonValue(json, "bsFlag");
            String tradePriceStr = extractJsonValue(json, "tradePrice");
            String tradeVolumeStr = extractJsonValue(json, "tradeVolume");
            String askOrderId = extractJsonValue(json, "askOrderId");
            String bidOrderId = extractJsonValue(json, "bidOrderId");
            
            // 解析价格和数量
            Double tradePrice = null;
            Integer tradeVolume = null;
            
            // 按照正确的字段定义解析
            if (tradePriceStr != null && isNumeric(tradePriceStr)) {
                // 价格需要除以10000转换为实际价格（从分转为元）
                tradePrice = Double.parseDouble(tradePriceStr) / 10000.0;
            }
            
            if (tradeVolumeStr != null && isNumeric(tradeVolumeStr)) {
                tradeVolume = Integer.parseInt(tradeVolumeStr);
            }
            
            // 如果字段为空或无效，使用默认值
            if (tradePrice == null || tradePrice <= 0) {
                tradePrice = 10.0; // 默认价格
            }
            if (tradeVolume == null || tradeVolume <= 0) {
                tradeVolume = 100; // 默认数量
            }
            
            // 验证必要字段
            if (exchangeCode != null && rawDate != null && rawTime != null && tradeId != null) {
                
                return new TradeExecution(
                    exchangeCode, 
                    rawDate, 
                    rawTime, 
                    tradeId,
                    tradeCode != null && !tradeCode.isEmpty() ? tradeCode : exchangeCode,
                    orderCode != null && !orderCode.isEmpty() ? orderCode : exchangeCode,
                    bsFlag != null && !bsFlag.isEmpty() ? bsFlag : "B",
                    tradePrice, 
                    tradeVolume,
                    askOrderId != null && !askOrderId.isEmpty() ? askOrderId : tradeId,
                    bidOrderId != null && !bidOrderId.isEmpty() ? bidOrderId : tradeId
                );
            }
        } catch (Exception e) {
            System.err.println("解析TradeExecution失败: " + json + ", 错误: " + e.getMessage());
        }
        
        // 返回默认值
        return createDefaultTradeExecution();
    }
    
    /**
     * 判断字符串是否为数字
     */
    private static boolean isNumeric(String str) {
        if (str == null || str.isEmpty()) {
            return false;
        }
        try {
            Double.parseDouble(str);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }
    
    /**
     * 从JSON字符串中提取指定字段的值
     */
    private static String extractJsonValue(String json, String fieldName) {
        try {
            // 创建正则表达式匹配 "fieldName": "value" 或 "fieldName": value
            String regex = "\"" + fieldName + "\"\\s*:\\s*\"?([^,}\"]+)\"?";
            Pattern pattern = Pattern.compile(regex);
            Matcher matcher = pattern.matcher(json);
            
            if (matcher.find()) {
                return matcher.group(1).trim();
            }
        } catch (Exception e) {
            System.err.println("提取JSON字段失败: " + fieldName + ", JSON: " + json + ", 错误: " + e.getMessage());
        }
        return null;
    }
    
    /**
     * 创建默认OrderRequest（用于错误处理）
     */
    private static OrderRequest createDefaultOrderRequest() {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS"));
        return new OrderRequest("SZ", 
                              LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd")),
                              LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmssSSS")),
                              "DEFAULT_ORDER_" + timestamp,
                              "DEFAULT_EX_ORDER_" + timestamp,
                              "BUY",
                              "000001",
                              10.0,
                              1000);
    }
    
    /**
     * 创建默认TradeExecution（用于错误处理）
     */
    private static TradeExecution createDefaultTradeExecution() {
        String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS"));
        return new TradeExecution("SZ",
                                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd")),
                                LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmssSSS")),
                                "DEFAULT_TRADE_" + timestamp,
                                "000001",
                                "000001",
                                "BUY",
                                10.0,
                                1000,
                                "DEFAULT_ASK_" + timestamp,
                                "DEFAULT_BID_" + timestamp);
    }
    
    /**
     * 创建Kafka生产者（用于测试数据发送）
     */
    public static FlinkKafkaProducer<String> createKafkaProducer(TradingConfig config, String topic) {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", config.getKafkaBootstrapServers());
        properties.setProperty("acks", "1");
        properties.setProperty("retries", "3");
        properties.setProperty("batch.size", "16384");
        properties.setProperty("linger.ms", "1");
        properties.setProperty("buffer.memory", "33554432");
        
        return new FlinkKafkaProducer<>(topic, new SimpleStringSchema(), properties);
    }
}
