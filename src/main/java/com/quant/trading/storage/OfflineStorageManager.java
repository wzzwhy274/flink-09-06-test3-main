package com.quant.trading.storage;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.model.OrderRequest;
import com.quant.trading.model.TradeExecution;
import com.quant.trading.model.WindowFeatures;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * 离线存储管理器
 * 实现双重存储：原始数据保存为CSV文件，特征数据保存到SQLite数据库
 */
public class OfflineStorageManager extends RichSinkFunction<WindowFeatures> {
    private static final long serialVersionUID = 1L;
    
    private final TradingConfig config;
    private transient Connection sqliteConnection;
    private transient ConcurrentMap<String, FileWriter> csvWriters;
    private transient PreparedStatement insertStatement;
    
    public OfflineStorageManager(TradingConfig config) {
        this.config = config;
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // 初始化SQLite数据库
        initializeSQLiteDatabase();
        
        // 初始化CSV写入器映射
        csvWriters = new ConcurrentHashMap<>();
        
        // 创建存储目录
        createStorageDirectories();
    }
    
    @Override
    public void invoke(WindowFeatures features, Context context) throws Exception {
        // 存储特征数据到SQLite
        storeFeaturesToSQLite(features);
        
        // 注意：原始数据存储需要在流处理过程中单独处理
        // 这里只处理特征数据的存储
    }
    
    @Override
    public void close() throws Exception {
        super.close();
        
        // 关闭CSV写入器
        if (csvWriters != null) {
            for (FileWriter writer : csvWriters.values()) {
                try {
                    writer.close();
                } catch (IOException e) {
                    System.err.println("关闭CSV写入器失败: " + e.getMessage());
                }
            }
        }
        
        // 关闭SQLite连接
        if (sqliteConnection != null && !sqliteConnection.isClosed()) {
            sqliteConnection.close();
        }
    }
    
    /**
     * 初始化SQLite数据库
     */
    private void initializeSQLiteDatabase() throws SQLException {
        // 确保数据库目录存在
        File dbDir = new File(config.getSqliteDbPath()).getParentFile();
        if (!dbDir.exists()) {
            dbDir.mkdirs();
        }
        
        // 连接SQLite数据库
        sqliteConnection = DriverManager.getConnection("jdbc:sqlite:" + config.getSqliteDbPath());
        
        // 创建特征表
        String createTableSQL = "CREATE TABLE IF NOT EXISTS window_features (" +
            "id INTEGER PRIMARY KEY AUTOINCREMENT," +
            "symbol TEXT NOT NULL," +
            "window_start TEXT NOT NULL," +
            "window_end TEXT NOT NULL," +
            "total_order_count INTEGER," +
            "buy_order_ratio REAL," +
            "sell_order_ratio REAL," +
            "avg_order_price REAL," +
            "order_volume_volatility REAL," +
            "total_trade_count INTEGER," +
            "total_trade_volume INTEGER," +
            "total_trade_amount REAL," +
            "avg_trade_price REAL," +
            "order_fill_rate REAL," +
            "price_slippage REAL," +
            "avg_order_trade_latency REAL," +
            "predicted_trend TEXT," +
            "actual_trend TEXT," +
            "is_prediction_correct INTEGER," +
            "reward REAL," +
            "created_at TEXT DEFAULT CURRENT_TIMESTAMP" +
            ")";
        
        try (Statement stmt = sqliteConnection.createStatement()) {
            stmt.execute(createTableSQL);
        }
        
        // 准备插入语句
        String insertSQL = "INSERT INTO window_features (" +
            "symbol, window_start, window_end, total_order_count, buy_order_ratio," +
            "sell_order_ratio, avg_order_price, order_volume_volatility," +
            "total_trade_count, total_trade_volume, total_trade_amount, avg_trade_price," +
            "order_fill_rate, price_slippage, avg_order_trade_latency," +
            "predicted_trend, actual_trend, is_prediction_correct, reward" +
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        
        insertStatement = sqliteConnection.prepareStatement(insertSQL);
    }
    
    /**
     * 创建存储目录
     */
    private void createStorageDirectories() throws IOException {
        // 创建原始数据存储目录
        Files.createDirectories(Paths.get(config.getRawDataPath()));
        
        // 为每个股票代码创建子目录
        for (String symbol : config.getSymbols()) {
            String symbolDir = config.getRawDataPath() + "/" + symbol;
            Files.createDirectories(Paths.get(symbolDir));
        }
    }
    
    /**
     * 存储特征数据到SQLite
     */
    private void storeFeaturesToSQLite(WindowFeatures features) throws SQLException {
        insertStatement.setString(1, features.getSymbol());
        insertStatement.setString(2, features.getWindowStart().toString());
        insertStatement.setString(3, features.getWindowEnd().toString());
        insertStatement.setInt(4, features.getTotalOrderCount() != null ? features.getTotalOrderCount() : 0);
        insertStatement.setDouble(5, features.getBuyOrderRatio() != null ? features.getBuyOrderRatio() : 0.0);
        insertStatement.setDouble(6, features.getSellOrderRatio() != null ? features.getSellOrderRatio() : 0.0);
        insertStatement.setDouble(7, features.getAvgOrderPrice() != null ? features.getAvgOrderPrice() : 0.0);
        insertStatement.setDouble(8, features.getOrderVolumeVolatility() != null ? features.getOrderVolumeVolatility() : 0.0);
        insertStatement.setInt(9, features.getTotalTradeCount() != null ? features.getTotalTradeCount() : 0);
        insertStatement.setInt(10, features.getTotalTradeVolume() != null ? features.getTotalTradeVolume() : 0);
        insertStatement.setDouble(11, features.getTotalTradeAmount() != null ? features.getTotalTradeAmount() : 0.0);
        insertStatement.setDouble(12, features.getAvgTradePrice() != null ? features.getAvgTradePrice() : 0.0);
        insertStatement.setDouble(13, features.getOrderFillRate() != null ? features.getOrderFillRate() : 0.0);
        insertStatement.setDouble(14, features.getPriceSlippage() != null ? features.getPriceSlippage() : 0.0);
        insertStatement.setDouble(15, features.getAvgOrderTradeLatency() != null ? features.getAvgOrderTradeLatency() : 0.0);
        insertStatement.setString(16, features.getPredictedTrend());
        insertStatement.setString(17, features.getActualTrend());
        insertStatement.setInt(18, features.getIsPredictionCorrect() != null && features.getIsPredictionCorrect() ? 1 : 0);
        insertStatement.setDouble(19, features.getReward() != null ? features.getReward() : 0.0);
        
        insertStatement.executeUpdate();
    }
    
    /**
     * 存储原始委托数据到CSV
     */
    public void storeOrderDataToCSV(String symbol, List<OrderRequest> orders) throws IOException {
        if (orders.isEmpty()) return;
        
        String dateStr = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String csvPath = String.format("%s/%s/%s/orders_%s.csv", 
                                     config.getRawDataPath(), symbol, dateStr, 
                                     LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmss")));
        
        // 确保目录存在
        Files.createDirectories(Paths.get(csvPath).getParent());
        
        try (FileWriter writer = new FileWriter(csvPath, true)) {
            // 写入CSV头部
            writer.append("exchangeCode,rawdate,rawtime,orderId,exchangeOrderId,orderType,orderCode,orderPrice,orderQuantity\n");
            
            // 写入数据
            for (OrderRequest order : orders) {
                writer.append(String.format("%s,%s,%s,%s,%s,%s,%s,%.2f,%d\n",
                    order.getExchangeCode(), order.getRawDate(), order.getRawTime(),
                    order.getOrderId(), order.getExchangeOrderId(), order.getOrderType(),
                    order.getOrderCode(), order.getOrderPrice(), order.getOrderQuantity()));
            }
        }
    }
    
    /**
     * 存储原始成交数据到CSV
     */
    public void storeTradeDataToCSV(String symbol, List<TradeExecution> trades) throws IOException {
        if (trades.isEmpty()) return;
        
        String dateStr = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String csvPath = String.format("%s/%s/%s/trades_%s.csv", 
                                     config.getRawDataPath(), symbol, dateStr,
                                     LocalDateTime.now().format(DateTimeFormatter.ofPattern("HHmmss")));
        
        // 确保目录存在
        Files.createDirectories(Paths.get(csvPath).getParent());
        
        try (FileWriter writer = new FileWriter(csvPath, true)) {
            // 写入CSV头部
            writer.append("exchangeCode,rawdate,rawtime,tradeId,tradeCode,orderCode,bsFlag,tradePrice,tradeVolume,askOrderId,bidOrderId\n");
            
            // 写入数据
            for (TradeExecution trade : trades) {
                writer.append(String.format("%s,%s,%s,%s,%s,%s,%s,%.2f,%d,%s,%s\n",
                    trade.getExchangeCode(), trade.getRawDate(), trade.getRawTime(),
                    trade.getTradeId(), trade.getTradeCode(), trade.getOrderCode(),
                    trade.getBsFlag(), trade.getTradePrice(), trade.getTradeVolume(),
                    trade.getAskOrderId(), trade.getBidOrderId()));
            }
        }
    }
    
    /**
     * 查询特征数据
     */
    public ResultSet queryFeatures(String symbol, int limit) throws SQLException {
        String querySQL = "SELECT * FROM window_features WHERE symbol = ? ORDER BY created_at DESC LIMIT ?";
        PreparedStatement queryStmt = sqliteConnection.prepareStatement(querySQL);
        queryStmt.setString(1, symbol);
        queryStmt.setInt(2, limit);
        return queryStmt.executeQuery();
    }
    
    /**
     * 获取预测准确率
     */
    public double getPredictionAccuracy(String symbol) throws SQLException {
        String querySQL = "SELECT " +
            "COUNT(*) as total," +
            "SUM(CASE WHEN is_prediction_correct = 1 THEN 1 ELSE 0 END) as correct " +
            "FROM window_features " +
            "WHERE symbol = ? AND actual_trend IS NOT NULL";
        
        try (PreparedStatement stmt = sqliteConnection.prepareStatement(querySQL)) {
            stmt.setString(1, symbol);
            ResultSet rs = stmt.executeQuery();
            
            if (rs.next()) {
                int total = rs.getInt("total");
                int correct = rs.getInt("correct");
                return total > 0 ? (double) correct / total : 0.0;
            }
        }
        
        return 0.0;
    }
}
