@echo off
echo 启动量化交易流处理系统（Kafka模式）...
echo.

REM 检查Java版本
java -version
echo.

REM 编译项目
echo 编译项目...
call mvn clean compile
if %errorlevel% neq 0 (
    echo 编译失败！
    pause
    exit /b 1
)

echo.
echo 编译成功！启动系统（Kafka模式）...
echo 请确保Kafka服务已启动！
echo.

REM 运行系统（Kafka模式）
call mvn exec:java -Dexec.mainClass="com.quant.trading.QuantTradingSystem" -Dexec.args="kafka 192.168.56.151:9092"

pause
