package com.quant.trading.processor;

import com.quant.trading.config.TradingConfig;
import com.quant.trading.model.WindowFeatures;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Q-learning强化学习预测器
 * 使用ListState保存最近10个窗口的特征，按线性递减权重计算加权特征
 * 使用ValueState保存Q-learning模型状态和预测结果
 */
public class QLearningPredictor extends KeyedProcessFunction<String, WindowFeatures, WindowFeatures> {
    private static final long serialVersionUID = 1L;
    
    private final TradingConfig config;
    private final Random random = new Random();
    
    // 状态定义
    private transient ListState<WindowFeatures> historyState;      // 历史特征状态
    private transient ValueState<QTable> qTableState;             // Q表状态
    private transient ValueState<Double> lastPriceState;          // 上次价格状态
    
    // Q-learning参数
    private static final int NUM_ACTIONS = 3;  // UP, DOWN, FLAT
    private static final int NUM_FEATURES = 12; // 特征维度
    
    public QLearningPredictor(TradingConfig config) {
        this.config = config;
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // 初始化历史特征状态
        ListStateDescriptor<WindowFeatures> historyDescriptor = new ListStateDescriptor<>(
            "history-features",
            TypeInformation.of(new TypeHint<WindowFeatures>() {})
        );
        historyState = getRuntimeContext().getListState(historyDescriptor);
        
        // 初始化Q表状态
        ValueStateDescriptor<QTable> qTableDescriptor = new ValueStateDescriptor<>(
            "q-table",
            TypeInformation.of(new TypeHint<QTable>() {})
        );
        qTableState = getRuntimeContext().getState(qTableDescriptor);
        
        // 初始化价格状态
        ValueStateDescriptor<Double> priceDescriptor = new ValueStateDescriptor<>(
            "last-price",
            TypeInformation.of(new TypeHint<Double>() {})
        );
        lastPriceState = getRuntimeContext().getState(priceDescriptor);
    }
    
    @Override
    public void processElement(WindowFeatures features, Context ctx, Collector<WindowFeatures> out) throws Exception {
        // 获取当前状态
        QTable qTable = qTableState.value();
        if (qTable == null) {
            qTable = new QTable(NUM_FEATURES, NUM_ACTIONS);
            qTableState.update(qTable);
        }
        
        Double lastPrice = lastPriceState.value();
        if (lastPrice == null) {
            lastPrice = features.getAvgTradePrice() != null ? features.getAvgTradePrice() : 10.0;
        }
        
        // 计算实际趋势
        features.calculateActualTrend(lastPrice);
        
        // 获取历史特征并计算加权特征
        List<WindowFeatures> history = new ArrayList<>();
        for (WindowFeatures h : historyState.get()) {
            history.add(h);
        }
        
        // 添加当前特征到历史
        history.add(features);
        
        // 保持历史长度不超过配置的最大值
        if (history.size() > config.getMaxHistoryWindows()) {
            history = history.subList(history.size() - config.getMaxHistoryWindows(), history.size());
        }
        
        // 更新历史状态
        historyState.clear();
        for (WindowFeatures h : history) {
            historyState.add(h);
        }
        
        // 计算加权特征
        double[] weightedFeatures = calculateWeightedFeatures(history);
        
        // 使用Q-learning进行预测
        int predictedAction = predictAction(qTable, weightedFeatures);
        String predictedTrend = actionToString(predictedAction);
        features.setPredictedTrend(predictedTrend);
        
        // 如果有历史数据，验证上次预测并更新Q表
        if (history.size() > 1) {
            WindowFeatures lastFeatures = history.get(history.size() - 2);
            if (lastFeatures.getActualTrend() != null) {
                // 计算奖励
                double reward = lastFeatures.getIsPredictionCorrect() ? 1.0 : -1.0;
                
                // 更新Q表
                updateQTable(qTable, lastFeatures.getFeatureVector(), 
                           stringToAction(lastFeatures.getPredictedTrend()), 
                           reward, weightedFeatures, predictedAction);
                
                qTableState.update(qTable);
            }
        }
        
        // 验证当前预测
        features.validatePrediction();
        
        // 详细日志输出
        printDetailedLog(features, predictedAction, history);
        
        // 更新价格状态
        if (features.getAvgTradePrice() != null) {
            lastPriceState.update(features.getAvgTradePrice());
        }
        
        // 输出结果
        out.collect(features);
    }
    
    /**
     * 计算加权特征（线性递减权重：10→1）
     */
    private double[] calculateWeightedFeatures(List<WindowFeatures> history) {
        double[] weightedFeatures = new double[NUM_FEATURES];
        double totalWeight = 0.0;
        
        for (int i = 0; i < history.size(); i++) {
            double weight = history.size() - i; // 线性递减权重
            totalWeight += weight;
            
            double[] features = history.get(i).getFeatureVector();
            for (int j = 0; j < NUM_FEATURES; j++) {
                weightedFeatures[j] += features[j] * weight;
            }
        }
        
        // 归一化
        if (totalWeight > 0) {
            for (int i = 0; i < NUM_FEATURES; i++) {
                weightedFeatures[i] /= totalWeight;
            }
        }
        
        return weightedFeatures;
    }
    
    /**
     * 使用ε-贪婪策略选择动作
     */
    private int predictAction(QTable qTable, double[] features) {
        if (random.nextDouble() < config.getEpsilon()) {
            // 探索：随机选择动作
            return random.nextInt(NUM_ACTIONS);
        } else {
            // 利用：选择Q值最大的动作
            return qTable.getBestAction(features);
        }
    }
    
    /**
     * 更新Q表
     */
    private void updateQTable(QTable qTable, double[] state, int action, double reward, 
                            double[] nextState, int nextAction) {
        double currentQ = qTable.getQValue(state, action);
        double nextQ = qTable.getQValue(nextState, nextAction);
        
        // Q-learning更新公式
        double newQ = currentQ + config.getLearningRate() * 
                     (reward + config.getDiscountFactor() * nextQ - currentQ);
        
        qTable.setQValue(state, action, newQ);
    }
    
    /**
     * 打印详细日志
     */
    private void printDetailedLog(WindowFeatures features, int predictedAction, List<WindowFeatures> history) throws Exception {
        // 获取Q表状态用于显示
        QTable qTable = qTableState.value();
        if (qTable == null) {
            qTable = new QTable(NUM_FEATURES, NUM_ACTIONS);
        }
        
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
           .append(", 平均委托价格 = ").append(String.format("%.2f", features.getAvgOrderPrice()))
           .append(", 委托量波动率 = ").append(String.format("%.4f", features.getOrderVolumeStdDev()))
           .append(", 总成交量 = ").append(features.getTotalTradeVolume())
           .append(", 总成交金额 = ").append(String.format("%.2f", features.getTotalTradeAmount()))
           .append(", 平均成交价格 = ").append(String.format("%.2f", features.getAvgTradePrice()))
           .append(", 成交笔数 = ").append(features.getTradeCount())
           .append(", 委托成交率 = ").append(String.format("%.2f", features.getOrderFillRate()))
           .append(", 价格滑点 = ").append(String.format("%.4f", features.getPriceSlippage()))
           .append(", 委托-成交时延 = ").append(String.format("%.2f", features.getAvgOrderTradeDelay())).append("s\n");
        
        // Q表特征状态
        double[] featureVector = features.getFeatureVector();
        int[] bins = qTable.discretizeFeatures(featureVector);
        double[] qValues = qTable.getQValues(featureVector);
        log.append("【Q表状态】")
           .append("特征分箱 = [").append(bins[0]).append(",").append(bins[1]).append("]")
           .append(", Q值 = [UP:").append(String.format("%.3f", qValues[0]))
           .append(", DOWN:").append(String.format("%.3f", qValues[1]))
           .append(", FLAT:").append(String.format("%.3f", qValues[2])).append("]")
           .append(", 历史窗口数 = ").append(history.size()).append("\n");
        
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
    
    /**
     * 动作转换为字符串
     */
    private String actionToString(int action) {
        switch (action) {
            case 0: return "UP";
            case 1: return "DOWN";
            case 2: return "FLAT";
            default: return "FLAT";
        }
    }
    
    /**
     * 字符串转换为动作
     */
    private int stringToAction(String trend) {
        switch (trend) {
            case "UP": return 0;
            case "DOWN": return 1;
            case "FLAT": return 2;
            default: return 2;
        }
    }
    
    /**
     * 简化的Q表实现
     */
    public static class QTable implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        
        private final double[][][] qValues; // [feature_bin][action] = q_value
        private final int numFeatureBins = 10; // 特征离散化分箱数
        
        public QTable(int numFeatures, int numActions) {
            this.qValues = new double[numFeatures][numFeatureBins][numActions];
        }
        
        public double getQValue(double[] features, int action) {
            int[] bins = discretizeFeatures(features);
            return qValues[bins[0]][bins[1]][action];
        }
        
        public void setQValue(double[] features, int action, double value) {
            int[] bins = discretizeFeatures(features);
            qValues[bins[0]][bins[1]][action] = value;
        }
        
        public int getBestAction(double[] features) {
            int[] bins = discretizeFeatures(features);
            int bestAction = 0;
            double bestQ = qValues[bins[0]][bins[1]][0];
            
            for (int action = 1; action < qValues[bins[0]][bins[1]].length; action++) {
                if (qValues[bins[0]][bins[1]][action] > bestQ) {
                    bestQ = qValues[bins[0]][bins[1]][action];
                    bestAction = action;
                }
            }
            
            return bestAction;
        }
        
        public double[] getQValues(double[] features) {
            int[] bins = discretizeFeatures(features);
            return qValues[bins[0]][bins[1]].clone();
        }
        
        public int[] discretizeFeatures(double[] features) {
            int[] bins = new int[2]; // 简化：只使用前两个特征
            bins[0] = Math.min((int) (Math.abs(features[0]) * 2), numFeatureBins - 1);
            bins[1] = Math.min((int) (Math.abs(features[1]) * 2), numFeatureBins - 1);
            return bins;
        }
    }
}
