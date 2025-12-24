# 量化交易流处理系统

基于Apache Flink的实时量化交易流处理系统，支持多数据源、特征提取、Q-learning强化学习预测和离线存储。

## 快速开始

1. **构建项目**：
   ```bash
   mvn clean package
   ```

2. **运行系统**：
   ```bash
   java -jar target/flink-quant-trading-1.0.0.jar
   ```

3. **查看数据**：
   ```bash
   javac -encoding UTF-8 ViewDatabase.java
   java -cp "target/flink-quant-trading-1.0.0.jar;." ViewDatabase
   ```

## 系统特性

- **多数据源支持**：模拟数据生成和Kafka接入
- **事件时间处理**：支持乱序数据处理和水位线机制
- **实时特征提取**：委托流和订单流特征分析
- **Q-learning预测**：强化学习模型预测价格趋势
- **离线存储**：CSV原始数据和SQLite特征数据双重存储
- **个人开发者友好**：简洁的代码结构和清晰的注释

## 技术栈

- **Apache Flink 1.17**：流处理引擎（支持事件时间窗口和水位线）
- **Java 11**：开发语言
- **Maven**：构建工具
- **SQLite**：特征数据存储
- **Kafka**：消息队列（可选）

## 快速开始

### 1. 环境要求

- Java 11+
- Maven 3.6+
- （可选）Kafka 2.8+

### 2. 编译项目

```bash
mvn clean compile
```

### 3. 运行系统

#### 方式一：使用JAR文件运行（推荐）

```bash
# 首先构建JAR文件
mvn clean package

# 运行系统
java -jar target/flink-quant-trading-1.0.0.jar

java -jar target/flink-quant-trading-1.0.0.jar kafka 192.168.56.151:9092
```

#### 方式二：使用批处理脚本运行（Windows）

```bash
# 直接运行批处理脚本
.\run.bat
```

#### 方式三：使用Maven运行

```bash
# 模拟数据模式（推荐用于测试）
mvn exec:java -Dexec.mainClass="com.quant.trading.QuantTradingSystem"

# Kafka模式
mvn exec:java -Dexec.mainClass="com.quant.trading.QuantTradingSystem" -Dexec.args="kafka localhost:9092"
```

### 4. 查看数据库数据

系统会将处理结果存储在SQLite数据库中，您可以使用以下命令查看数据库内容：

#### 方式一：使用提供的ViewDatabase工具

```bash
# 编译ViewDatabase工具
javac -encoding UTF-8 ViewDatabase.java

# 运行ViewDatabase查看数据库
java -cp "target/flink-quant-trading-1.0.0.jar;." ViewDatabase
```

ViewDatabase会显示：
- 数据库表结构
- 总记录数
- 最近的5条记录（包括股票代码、时间窗口、委托数量、成交数量、成交率、预测趋势、实际趋势以及预测是否正确）

#### 方式二：使用SQLite命令行工具

```bash
# 安装SQLite命令行工具（如果尚未安装）
# 然后连接到数据库
sqlite3 ./offline/features.db

# 查看表结构
.schema window_features

# 查询最近的10条记录
SELECT symbol, window_start, window_end, total_order_count, total_trade_count, 
       order_fill_rate, predicted_trend, actual_trend, is_prediction_correct 
FROM window_features 
ORDER BY created_at DESC 
LIMIT 10;

# 退出SQLite
.quit
```

### 5. 查看输出

系统运行后会实时输出每个窗口的特征和预测情况：

```
预测结果> WindowFeatures{symbol='000001', window=14:30:25~14:30:30, orders=15, trades=8, fillRate=53.33%, predicted=UP, actual=UP, correct=true, reward=1.0}
预测结果> WindowFeatures{symbol='000002', window=14:30:25~14:30:30, orders=12, trades=6, fillRate=50.00%, predicted=DOWN, actual=FLAT, correct=false, reward=-1.0}
```

## 配置说明

### 主要配置参数

在 `TradingConfig` 类中可以调整以下参数：

```java
// 数据源配置
dataSourceType = SIMULATION  // 或 KAFKA

// 流处理配置
windowSizeSeconds = 5        // 窗口大小（秒）
maxHistoryWindows = 10       // 最大历史窗口数
symbols = {"000001", "000002", "600000"}  // 监控股票代码

// 事件时间配置
maxOutOfOrdernessSeconds = 5 // 最大乱序时间（秒）
idleTimeoutSeconds = 10      // 空闲超时时间（秒）

// 存储配置
rawDataPath = "./offline/raw"     // 原始数据存储路径
sqliteDbPath = "./offline/features.db"  // SQLite数据库路径

// 模拟数据配置
simulationDataRate = 100     // 模拟数据生成速率（条/秒）
basePrice = 10.0            // 基础价格
priceVolatility = 0.02      // 价格波动率

// Q-learning配置
learningRate = 0.1          // 学习率
discountFactor = 0.9        // 折扣因子
epsilon = 0.1               // 探索率
```

## 事件时间处理

### 水位线机制
系统使用Flink的水位线机制处理乱序数据：

- **最大乱序时间**：5秒（可配置）
- **空闲超时**：10秒（可配置）
- **时间戳提取**：从数据的时间字段自动提取事件时间
- **窗口类型**：事件时间滚动窗口

### 时间对齐策略
```java
// 水位线策略配置
.assignTimestampsAndWatermarks(TradingWatermarkStrategy.forOrderStream(config))

// 事件时间窗口
.window(TumblingEventTimeWindows.of(Time.seconds(5)))
```

### 乱序数据处理
- 支持延迟到达的数据（最多5秒）
- 自动处理数据乱序问题
- 保证窗口计算的准确性

## 数据格式

### 委托流数据结构
```
["exchangeCode","rawdate","rawtime","orderId","exchangeOrderId","orderType","orderCode","orderPrice","orderQuantity"]
```

### 订单流数据结构
```
["exchangeCode","rawdate","rawtime","tradeId","tradeCode","orderCode","bsFlag","tradePrice","tradeVolume","askOrderId","bidOrderId"]
```

## 特征说明

### 委托流特征
- **总委托数**：窗口内委托订单总数
- **买卖委托比例**：买单和卖单的比例
- **平均委托价格**：委托价格的加权平均
- **委托量波动率**：委托数量的标准差

### 订单流特征
- **总成交量**：窗口内成交数量总和
- **总成交金额**：成交金额总和
- **平均成交价格**：成交价格的加权平均
- **成交笔数**：成交订单总数

### 关联特征
- **委托成交率**：成交笔数/委托笔数
- **价格滑点**：成交均价 - 委托均价
- **委托成交时延**：同订单ID的委托到成交时间差

## 存储结构

### 原始数据存储（CSV）
```
./offline/raw/
├── 000001/
│   └── 20231201/
│       ├── orders_143025.csv
│       └── trades_143025.csv
├── 000002/
│   └── 20231201/
│       ├── orders_143025.csv
│       └── trades_143025.csv
└── ...
```

### 特征数据存储（SQLite）
```sql
CREATE TABLE window_features (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    total_order_count INTEGER,
    buy_order_ratio REAL,
    sell_order_ratio REAL,
    avg_order_price REAL,
    order_volume_volatility REAL,
    total_trade_count INTEGER,
    total_trade_volume INTEGER,
    total_trade_amount REAL,
    avg_trade_price REAL,
    order_fill_rate REAL,
    price_slippage REAL,
    avg_order_trade_latency REAL,
    predicted_trend TEXT,
    actual_trend TEXT,
    is_prediction_correct INTEGER,
    reward REAL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);
```

## Kafka集成

### 1. 启动Kafka

```bash
# 启动Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# 启动Kafka
bin/kafka-server-start.sh config/server.properties
```

### 2. 创建Topic

```bash
# 创建委托流topic
bin/kafka-topics.sh --create --topic order-stream --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# 创建订单流topic
bin/kafka-topics.sh --create --topic trade-stream --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. 发送测试数据

```bash
# 发送委托流数据
echo "SZ,20231201,143025000,ORD_000001_000001,EX_ORD_000001_000001_1701234567890,BUY,000001,10.50,1000" | bin/kafka-console-producer.sh --topic order-stream --bootstrap-server localhost:9092

# 发送订单流数据
echo "SZ,20231201,143025000,TRD_000001_000001,000001,000001,BUY,10.48,800,ASK_000001_1701234567890,BID_000001_1701234567890" | bin/kafka-console-producer.sh --topic trade-stream --bootstrap-server localhost:9092
```

## 性能调优

### 1. 并行度设置
```java
config.setParallelism(4);  // 根据CPU核心数调整
```

### 2. 检查点间隔
```java
config.setCheckpointInterval(60000);  // 60秒
```

### 3. 窗口大小
```java
config.setWindowSizeSeconds(5);  // 5秒窗口
```

## 常见问题

### 1. Maven执行错误

**问题**：运行`mvn exec:java -Dexec.mainClass="com.quant.trading.QuantTradingSystem"`时出现LifecyclePhaseNotFoundException错误

**解决方案**：
1. 使用JAR文件运行（推荐）：
   ```bash
   mvn clean package
   java -jar target/flink-quant-trading-1.0.0.jar
   ```
2. 或使用批处理脚本（Windows）：
   ```bash
   .\run.bat
   ```

### 2. 编码问题

**问题**：编译时出现编码错误

**解决方案**：
```bash
# 使用UTF-8编码编译
javac -encoding UTF-8 ViewDatabase.java
```

### 3. 查看数据库内容

**问题**：如何查看系统处理的数据

**解决方案**：
1. 使用提供的ViewDatabase工具：
   ```bash
   javac -encoding UTF-8 ViewDatabase.java
   java -cp "target/flink-quant-trading-1.0.0.jar;." ViewDatabase
   ```
2. 或使用SQLite命令行工具：
   ```bash
   sqlite3 ./offline/features.db
   ```

### 4. 系统启动后立即退出

**问题**：系统启动后没有输出或立即退出

**解决方案**：
1. 检查Java版本是否为11或更高
2. 确保系统有足够的内存
3. 检查是否有其他程序占用端口

## 故障排除

### 1. 编码问题
确保所有文件使用UTF-8编码：
```bash
# 设置Maven编码
export MAVEN_OPTS="-Dfile.encoding=UTF-8"
```

### 2. 内存不足
调整JVM参数：
```bash
export MAVEN_OPTS="-Xmx2g -Xms1g"
```

### 3. Kafka连接失败
检查Kafka服务状态和网络连接：
```bash
telnet localhost 9092
```

## ViewDatabase工具使用说明

ViewDatabase是一个简单的Java工具，用于查看量化交易系统存储在SQLite数据库中的数据。

### 功能特性

- 显示数据库表结构
- 显示总记录数
- 显示最近的N条记录（默认为5条）
- 支持自定义查询语句

### 使用方法

1. **编译工具**
   ```bash
   javac -encoding UTF-8 ViewDatabase.java
   ```

2. **运行工具**
   ```bash
   java -cp "target/flink-quant-trading-1.0.0.jar;." ViewDatabase
   ```

3. **自定义查询**
   
   如果您想查看更多记录或自定义查询，可以修改ViewDatabase.java文件中的SQL语句：
   
   ```java
   // 修改此行以查看更多记录
   rs = stmt.executeQuery("SELECT ... FROM window_features ORDER BY created_at DESC LIMIT 10");
   ```

### 输出说明

工具输出包含以下信息：

1. **表结构**：显示window_features表的所有列及其数据类型
2. **总记录数**：显示数据库中的总记录数
3. **最近记录**：显示最近的N条记录，包括：
   - 股票代码
   - 时间窗口（开始时间和结束时间）
   - 委托数量
   - 成交数量
   - 成交率
   - 预测趋势（UP/DOWN/FLAT）
   - 实际趋势（UP/DOWN/FLAT）
   - 预测是否正确（是/否）

### 示例输出

```
表结构:
列名            数据类型
----            ------
id              INTEGER
symbol          TEXT
window_start    TEXT
window_end      TEXT
total_order_count       INTEGER
...
predicted_trend TEXT
actual_trend    TEXT
is_prediction_correct INTEGER
...

总记录数: 1188

最近的5条记录:
股票代码        窗口                    委托数  成交数  成交率  预测    实际    正确
-------         ----                    ----    ----    ----    ----    ----    ----
000001  2025-12-14T15:57:50.161222100~2025-12-14T15:57:55.161222100     82      89      100.00% DOWN    DOWN    是  
000002  2025-12-14T15:57:50.161222100~2025-12-14T15:57:55.161222100     78      86      100.00% DOWN    DOWN    是  
600000  2025-12-14T15:57:50.161222100~2025-12-14T15:57:55.161222100     90      87      96.67%  FLAT    DOWN    否
000001  2025-12-14T15:57:50.240102500~2025-12-14T15:57:55.240102500     92      73      79.35%  DOWN    UP      否  
000002  2025-12-14T15:57:50.240665700~2025-12-14T15:57:55.240665700     75      84      100.00% FLAT    DOWN    否  
```

## 开发指南

### 项目结构
```
src/main/java/com/quant/trading/
├── config/           # 配置管理
├── datasource/       # 数据源
├── model/           # 数据模型
├── processor/       # 流处理器
├── storage/         # 存储管理
└── QuantTradingSystem.java  # 主程序
```

### 扩展开发

1. **添加新的特征**：在 `FeatureExtractor` 中扩展特征计算逻辑
2. **改进预测模型**：在 `QLearningPredictor` 中优化Q-learning算法
3. **支持新数据源**：在 `datasource` 包中添加新的数据源实现
4. **增强存储功能**：在 `OfflineStorageManager` 中添加新的存储方式

## 许可证

MIT License

## 联系方式

如有问题或建议，请提交Issue或Pull Request。
