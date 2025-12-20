@echo off
echo 启动量化交易流处理系统...
echo.

REM 检查Java版本
java -version
echo.

REM 编译项目
echo 编译项目...
call mvn compile
if %errorlevel% neq 0 (
    echo 编译失败！
    pause
    exit /b 1
)

echo.
echo 编译成功！启动系统...
echo.

REM 运行系统（模拟数据模式）
call java -jar target/flink-quant-trading-1.0.0.jar

pause
