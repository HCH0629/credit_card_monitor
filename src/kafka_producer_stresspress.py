# stress_test_producer.py
import json
import time
import random
import sys
import argparse
from datetime import datetime
from kafka import KafkaProducer

def create_producer(servers):
    return KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )

def generate_transaction(customer):
    return {
        'card_id': customer['card_id'],
        'customer_id': customer['customer_id'],
        'amount': round(random.uniform(10, 5000), 2),
        'merchant': f"MERCHANT_{random.randint(1, 10)}", # 增加商家數量
        'timestamp': int(datetime.now().timestamp()*1000)  # 使用毫秒時間戳
    }

# def run_stress_test(producer, topic, rate, duration):
#     customers = [{'customer_id': f'CUST{i:04d}', 'card_id': f'{i:016d}'} for i in range(1, 10000)]
#     # 製造幾個熱點卡號，來測試狀態處理
#     hot_cards = random.sample(customers, 5)

#     print(f"開始壓力測試：目標速率 {rate} rec/s，持續 {duration} 秒。")
#     start_time = time.time()
#     total_sent = 0

#     while time.time() - start_time < duration:
#         # 80% 的機率產生普通交易，20% 的機率使用熱點卡號
#         if random.random() < 0.8:
#             customer = random.choice(customers)
#         else:
#             customer = random.choice(hot_cards)
        
#         transaction = generate_transaction(customer)
#         producer.send(topic, key=transaction['card_id'], value=transaction)
#         total_sent += 1

#         # 簡單的速率控制器
#         if total_sent % 1000 == 0:
#             elapsed = time.time() - start_time
#             current_rate = total_sent / elapsed if elapsed > 0 else 0
#             print(f"已發送 {total_sent} 筆，目前速率: {current_rate:.0f} rec/s")
            
#             # 如果當前速率高於目標，稍微等待
#             if current_rate > rate:
#                 time.sleep(0.01)

def run_stress_test(producer, topic, rate, duration):
    customers = [{'customer_id': f'CUST{i:05d}', 'card_id': f'{i:016d}'} for i in range(1, 10000)]
    # [
    # {'customer_id': 'CUST08123', 'card_id': '0000000000008123'},
    # {'customer_id': 'CUST00456', 'card_id': '0000000000000456'},
    # {'customer_id': 'CUST09876', 'card_id': '0000000000009876'},
    # {'customer_id': 'CUST01111', 'card_id': '0000000000001111'},
    # {'customer_id': 'CUST05555', 'card_id': '0000000000005555'}
    # ] 有多個

    hot_cards = random.sample(customers, 5)
    # 從上述 list 隨機挑50個

    print(f"開始壓力測試：目標速率 {rate} rec/s，持續 {duration} 秒。")
    start_time = time.time()
    total_sent = 0
    
    # --- 新的速率控制邏輯 ---
    batch_size = 500  # 每發送 50 筆，就校準一次速率
    records_in_batch = 0
    batch_start_time = time.time()
    # -------------------------

    while time.time() - start_time < duration:
        if random.random() < 0.8:
            customer = random.choice(customers)
        else:
            customer = random.choice(hot_cards)
        
        transaction = generate_transaction(customer)
        producer.send(topic, key=transaction['card_id'], value=transaction)
        total_sent += 1
        records_in_batch += 1

        # 當一個批次發送完成後，進行速率校準
        if records_in_batch >= batch_size:
            # 1. 計算這個批次預期應該花費的時間
            expected_duration = batch_size / rate
            
            # 2. 計算這個批次實際花費的時間
            actual_duration = time.time() - batch_start_time
            
            # 3. 計算需要額外睡眠的時間
            sleep_time = expected_duration - actual_duration
            if sleep_time > 0:
                time.sleep(sleep_time)

            # 4. 重置下一批次的計時器和計數器
            records_in_batch = 0
            batch_start_time = time.time()

            # # (可選) 每隔幾秒印一次狀態，避免洗版
            # if total_sent % (rate * 5) < batch_size : # 大約每 5 秒印一次
            #      print(f"已發送 {total_sent} 筆...")

            if total_sent % 1000 == 0:
                elapsed = time.time() - start_time
                current_rate = total_sent / elapsed if elapsed > 0 else 0
                print(f"已發送 {total_sent} 筆，目前速率: {current_rate:.0f} rec/s")

    producer.flush()
    end_time = time.time()
    total_time = end_time - start_time
    final_rate = total_sent / total_time
    print("\n壓力測試完成！")
    print(f"總耗時: {total_time:.2f} 秒")
    print(f"總發送筆數: {total_sent}")
    print(f"平均速率: {final_rate:.2f} rec/s")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Flink 信用卡交易壓力測試生產者")
    parser.add_argument('--rate', type=int, default=1000, help="目標每秒發送筆數")
    parser.add_argument('--duration', type=int, default=10, help="測試持續時間（秒）")
    parser.add_argument('--servers', type=str, default='kafka:29092', help="Kafka 伺服器地址")
    parser.add_argument('--topic', type=str, default='credit-card-transactions', help="Kafka 主題")
    
    args = parser.parse_args()
    
    try:
        kafka_producer = create_producer(args.servers)
        run_stress_test(kafka_producer, args.topic, args.rate, args.duration)
    except Exception as e:
        print(f"發生錯誤: {e}")
    finally:
        if 'kafka_producer' in locals():
            kafka_producer.close()