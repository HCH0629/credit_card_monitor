# kafka_producer.py - 用於產生測試資料的 Kafka 生產者
import json
import time
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer

class CreditCardDataGenerator:
    def __init__(self, kafka_servers='kafka:29092'):
        self.producer = KafkaProducer(
            bootstrap_servers=kafka_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        self.topic = 'credit-card-transactions'
        
        # 範例信用卡和客戶資料
        self.customers = [
            {'customer_id': 'CUST001', 'card_id': '1234567890123456'},
            {'customer_id': 'CUST002', 'card_id': '9876543210987654'},
            {'customer_id': 'CUST003', 'card_id': '5555666677778888'},
            {'customer_id': 'CUST004', 'card_id': '1111222233334444'},
        ]
        
        self.merchants = [
            '全家便利商店',
            '7-ELEVEN',
            '星巴克',
            '麥當勞',
            '家樂福',
            '誠品書店',
            '大潤發',
            '新光三越'
        ]
    
    def generate_transaction(self, customer_data=None, timestamp=None):
        """產生單筆交易資料"""
        if customer_data is None:
            customer_data = random.choice(self.customers)
        
        if timestamp is None:
            timestamp = int(datetime.now().timestamp() * 1000)  # 使用毫秒時間戳
        
        transaction = {
            'card_id': customer_data['card_id'],
            'customer_id': customer_data['customer_id'],
            'amount': round(random.uniform(10, 1000), 2),
            'merchant': random.choice(self.merchants),
            'timestamp': timestamp
        }
        print(transaction)
        return transaction
    
    def generate_normal_transactions(self, count=10):
        """產生正常交易資料"""
        print(f"正在產生 {count} 筆正常交易...")
        
        for i in range(count):
            transaction = self.generate_transaction()
            
            # 發送到 Kafka
            self.producer.send(
                self.topic,
                key=transaction['card_id'],
                value=transaction
            )
            
            print(f"已發送交易: {transaction}")
            # time.sleep(random.uniform(1, 2))  # 隨機間隔1-5秒
    
    def generate_duplicate_transactions(self, customer_id='CUST001', count=3):
        """產生重複交易資料以觸發告警"""
        print(f"正在產生 {count} 筆重複交易以觸發告警...")
        
        customer_data = next(c for c in self.customers if c['customer_id'] == customer_id)
        base_time = int(datetime.now().timestamp())

        transaction1 = {
            'card_id': '1234567890123456',  # 使用固定的卡號
            'customer_id': 'CUST001',
            'amount': round(random.uniform(10, 1000), 2),
            'merchant': '台北101',
            'timestamp': int(datetime.now().timestamp() * 1000)  # 使用毫秒時間戳
        }

        transaction2 = {
            'card_id': '1234567890123456',  # 使用固定的卡號
            'customer_id': 'CUST002',
            'amount': round(random.uniform(10, 1000), 2),
            'merchant': '台北101',
            'timestamp': int(datetime.now().timestamp() * 1000)  # 使用毫秒時間戳
        }

        for i in range(count):
            # 在2分鐘內產生多筆交易
            timestamp = base_time + (i * 60 * 1000)  # 每分鐘一筆
            transaction1 = transaction1.copy()
            
            # 發送到 Kafka
            self.producer.send(
                self.topic,
                key=transaction1['card_id'],
                value=transaction1
            )
            
            print(f"已發送重複交易: {transaction1}")
            # time.sleep(1)

        for i in range(2):
            # 在2分鐘內產生多筆交易
            timestamp = base_time + (i * 60 * 1000)  # 每分鐘一筆
            transaction2 = transaction2.copy()
            
            # 發送到 Kafka
            self.producer.send(
                self.topic,
                key=transaction2['card_id'],
                value=transaction2
            )
            
            print(f"已發送重複交易: {transaction2}")
            # time.sleep(1)
    
    def run_demo(self):
        """執行示範程式"""
        print("開始信用卡交易資料產生器...")
        
        # 先產生一些正常交易
        self.generate_normal_transactions(5)
        
        # 等待一下
        # time.sleep(5)
        
        # 產生重複交易觸發告警
        self.generate_duplicate_transactions('CUST001', 3)
        
        # 繼續產生正常交易
        # time.sleep(5)
        # self.generate_normal_transactions(5)
        
        print("資料產生完成!")
        self.producer.close()

if __name__ == "__main__":
    generator = CreditCardDataGenerator()
    generator.run_demo()