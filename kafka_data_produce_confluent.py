import csv
import threading
from confluent_kafka import Producer
import json
import time
import logging

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger('kafka_file_sender')

class FileToKafkaSender:
    def __init__(self, bootstrap_servers):
        """初始化Kafka生产者"""
        self.producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'retries': 3,
            'batch.size': 16384,
            'linger.ms': 10
        })

    def delivery_report(self, err, msg):
        """消息发送回调函数"""
        if err is not None:
            logger.error(f'消息发送失败: {err}')
        else:
            logger.debug(f'消息发送成功: {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}')

    def send_file_to_kafka(self, file_path, topic, fieldname, delay=0.001):
        """读取文件内容并发送到Kafka指定主题"""
        try:
            logger.info(f"开始处理文件: {file_path}, 主题: {topic}")
            
            # 尝试不同的编码格式
            encodings = ['utf-8', 'gbk', 'gb2312', 'utf-8-sig', 'latin1']
            file_content = None
            used_encoding = None
            
            for encoding in encodings:
                try:
                    with open(file_path, 'r', encoding=encoding) as file:
                        file_content = file.readlines()
                        used_encoding = encoding
                        logger.info(f"成功使用编码 {encoding} 读取文件: {file_path}")
                        break
                except UnicodeDecodeError:
                    continue
            
            if file_content is None:
                logger.error(f"无法读取文件 {file_path}，尝试了所有编码格式")
                return
            
            # 跳过第一行（中文表头）
            if len(file_content) > 1:
                data_lines = file_content[1:]
            else:
                data_lines = file_content
            
            for line in data_lines:
                line = line.strip()
                if not line:  # 跳过空行
                    continue
                    
                # 解析CSV行
                row_data = [field.strip() for field in line.split(',')]
                
                # 确保行数据长度与字段名长度匹配
                if len(row_data) >= len(fieldname):
                    # 创建字典，处理空字段
                    row = {}
                    for i, field in enumerate(fieldname):
                        value = row_data[i] if i < len(row_data) else ""
                        # 对于空字段，根据字段类型设置默认值
                        if not value:
                            if field in ['tradeCode', 'orderCode']:
                                value = row_data[0] if row_data else "000000"  # 使用股票代码作为默认值
                            elif field == 'bsFlag':
                                value = "B"  # 默认买入
                            elif field in ['tradePrice', 'orderPrice']:
                                value = "0"  # 默认价格
                            elif field in ['tradeVolume', 'orderQuantity']:
                                value = "0"  # 默认数量
                            else:
                                value = ""  # 其他字段保持空
                        row[field] = value
                    
                    # 发送消息到Kafka
                    json_message = json.dumps(row, ensure_ascii=False)
                    logger.debug(f"发送消息: {json_message}")
                    
                    self.producer.produce(
                        topic,
                        value=json_message.encode('utf-8'),
                        callback=self.delivery_report
                    )
                    time.sleep(delay)
            
            # 等待所有消息发送完成
            self.producer.flush()
            logger.info(f"文件处理完成: {file_path}，使用编码: {used_encoding}")
        except Exception as e:
            logger.error(f"处理文件 {file_path} 时发生错误: {e}")
            import traceback
            traceback.print_exc()

    def start_sending(self, file1_path, topic1, fieldname1, file2_path, topic2, fieldname2):
        """启动两个线程分别处理两个文件"""
        # 创建线程
        thread1 = threading.Thread(target=self.send_file_to_kafka, args=(file1_path, topic1, fieldname1))
        thread2 = threading.Thread(target=self.send_file_to_kafka, args=(file2_path, topic2, fieldname2))

        # 启动线程
        thread1.start()
        thread2.start()

        # 等待两个线程完成
        thread1.join()
        thread2.join()

        logger.info("所有文件处理完成，Kafka生产者已关闭")

if __name__ == "__main__":
    # 配置Kafka服务器地址
    kafka_servers = '192.168.56.151:9092,192.168.56.152:9092,192.168.56.153:9092'  # 修改为你的Kafka服务器地址
    
    # 配置文件路径和对应的Kafka主题（使用当前目录的文件）
    file1_path = '逐笔成交.csv'      # 成交流文件
    topic1 = 'dbd_flow'                  # 成交流主题
    file2_path = '逐笔委托.csv'      # 委托流文件
    topic2 = 'dbc_flow'                  # 委托流主题
    fieldname1 = ["exchangeCode","rawdate","rawtime","tradeId","tradeCode","orderCode","bsFlag","tradePrice","tradeVolume","askOrderId","bidOrderId"]
    fieldname2 = ["exchangeCode","rawdate","rawtime","orderId","exchangeOrderId","orderType","orderCode","orderPrice","orderQuantity"]
  
    # 创建发送器实例并启动发送
    sender = FileToKafkaSender(kafka_servers)
    sender.start_sending(file1_path, topic1, fieldname1, file2_path, topic2, fieldname2)