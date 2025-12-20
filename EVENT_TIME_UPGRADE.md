# 事件时间处理升级说明

## 升级概述

本次升级将量化交易流处理系统从**处理时间窗口**升级为**事件时间窗口**，并增加了水位线机制来处理乱序数据。

## 主要改进

### 1. 数据模型增强
- **OrderRequest** 和 **TradeExecution** 模型新增 `getEventTimestamp()` 方法
- 支持从 `rawDate` 和 `rawTime` 字段自动解析事件时间
- 提供时间戳提取的容错机制

### 2. 水位线策略实现
- 创建 `TradingWatermarkStrategy` 类
- 支持配置化的最大乱序时间和空闲超时
- 使用 `forBoundedOutOfOrderness` 策略处理乱序数据

### 3. 事件时间窗口
- 从 `TumblingProcessingTimeWindows` 改为 `TumblingEventTimeWindows`
- 基于数据实际发生时间进行窗口计算
- 提高时间语义的准确性

### 4. 配置参数扩展
- `maxOutOfOrdernessSeconds`: 最大乱序时间（默认5秒）
- `idleTimeoutSeconds`: 空闲超时时间（默认10秒）

## 技术实现细节

### 时间戳提取
```java
public long getEventTimestamp() {
    if (timestamp != null) {
        return timestamp.toEpochSecond(ZoneOffset.UTC) * 1000;
    }
    // 从rawDate和rawTime解析
    String dateTimeStr = rawDate + rawTime;
    LocalDateTime dateTime = LocalDateTime.parse(dateTimeStr, 
        DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS"));
    return dateTime.toEpochSecond(ZoneOffset.UTC) * 1000;
}
```

### 水位线配置
```java
.assignTimestampsAndWatermarks(
    WatermarkStrategy.<OrderRequest>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((order, recordTimestamp) -> order.getEventTimestamp())
        .withIdleness(Duration.ofSeconds(10))
)
```

### 事件时间窗口
```java
.window(TumblingEventTimeWindows.of(Time.seconds(config.getWindowSizeSeconds())))
```

## 优势对比

### 处理时间 vs 事件时间

| 特性 | 处理时间 | 事件时间 |
|------|----------|----------|
| 时间准确性 | 基于处理时间，不准确 | 基于数据时间，准确 |
| 乱序处理 | 无法处理 | 支持乱序数据 |
| 延迟数据 | 无法处理 | 支持延迟数据 |
| 实现复杂度 | 简单 | 中等 |
| 性能 | 高 | 中等 |

## 适用场景

### 事件时间窗口适合：
- 需要准确时间语义的场景
- 数据可能乱序到达
- 需要处理延迟数据
- 对时间准确性要求高

### 处理时间窗口适合：
- 实时性要求极高
- 数据顺序性有保证
- 对时间准确性要求不高
- 简单快速实现

## 配置建议

### 生产环境配置
```java
// 根据数据源特点调整
maxOutOfOrdernessSeconds = 10;  // 网络延迟较大时增加
idleTimeoutSeconds = 30;        // 数据稀疏时增加
windowSizeSeconds = 5;          // 根据业务需求调整
```

### 测试环境配置
```java
// 快速测试配置
maxOutOfOrdernessSeconds = 2;   // 减少等待时间
idleTimeoutSeconds = 5;         // 快速检测空闲
windowSizeSeconds = 3;          // 更快的窗口计算
```

## 监控指标

建议监控以下指标：
- 水位线延迟
- 乱序数据比例
- 窗口计算延迟
- 数据丢失率

## 回滚方案

如果需要回滚到处理时间窗口：
1. 将 `TumblingEventTimeWindows` 改回 `TumblingProcessingTimeWindows`
2. 移除 `assignTimestampsAndWatermarks` 调用
3. 删除水位线相关配置

## 总结

本次升级显著提升了系统的时间处理能力，使其更适合处理真实世界的乱序数据，为量化交易提供了更准确的时间语义支持。
