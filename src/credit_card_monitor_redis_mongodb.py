'''
(以下情境並非真實需求，皆為個人自己想的題目，目的為設計架構)
情境：信用卡即時監控
條件：
    1. 當同一張卡在同一個地方，1分鐘內交易了兩次且金額相同   -> Event Stream
    2. 客戶為 VIP，且年齡大於 60                          -> 批次資料 (前一日計算，寫入 MDB 同步到 Redis)
    會立即觸發告警

資料流：
    MDB -> Redis (同步一份批次資料，降低 MDB 壓力)
    即時引擎 -> 讀取 Redis 判斷是否有符合批次資料
    即時引擎 -> 符合的客戶 寫入到 Kafka or MDB
'''

import json
from datetime import datetime
import logging
from pyflink.common import WatermarkStrategy, Types, SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext, MapFunction
from pyflink.datastream.state import ListStateDescriptor, StateTtlConfig, ValueStateDescriptor
from pyflink.common.typeinfo import Types
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.configuration import Configuration
from pyflink.common.time import Time
from pyflink.datastream.connectors.kafka import KafkaSink, KafkaRecordSerializationSchema, DeliveryGuarantee

# --- 匯入 DataHelper ---
from data_helper_redis_mongodb import DataHelper

# 設定日誌
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# class CreditCardTransaction:
#     def __init__(self, card_id, customer_id, amount, merchant, timestamp):
#         self.card_id = card_id
#         self.customer_id = customer_id
#         self.amount = amount
#         self.merchant = merchant
#         self.timestamp = timestamp
    
#     def to_dict(self):
#         return {
#             'card_id': self.card_id,
#             'customer_id': self.customer_id,
#             'amount': self.amount,
#             'merchant': self.merchant,
#             'timestamp': self.timestamp
#         }


# 寫入 MDB 的需求
class MongoSink(MapFunction):
    """
    自定義 Sink (實作為 MapFunction)：將告警資料寫入 MongoDB
    """
    def __init__(self):
        self.data_helper = None
        self.collection = None

    def open(self, runtime_context: RuntimeContext):
        """
        初始化：在 TaskManager 啟動時建立連線
        """
        self.data_helper = DataHelper()
        self.data_helper.connect()
        # 指定要寫入的 Database 和 Collection
        self.collection = self.data_helper.get_mongo_collection("customer_database", "high_risk_alerts")
        logger.info("--- [MongoSink] MongoDB 連線已建立 ---")

    def map(self, value):
        """
        處理每一筆進來的告警資料 (JSON 字串)
        """
        try:
            # 1. 解析 JSON
            alert_data = json.loads(value)
            
            # 2. 轉換時間格式 (可選)
            if 'alert_timestamp' in alert_data:
                try:
                    alert_data['created_at'] = datetime.strptime(alert_data['alert_timestamp'], '%Y-%m-%d %H:%M:%S')
                except:
                    alert_data['created_at'] = datetime.now()

            # 3. 寫入 MongoDB
            if self.collection is not None:
                self.collection.insert_one(alert_data)
                
        except Exception as e:
            logger.error(f"寫入 MongoDB 失敗: {e}")
            
        # MapFunction 需要有回傳值，我們可以回傳原始值讓這條流繼續，
        # 或者是回傳 None (如果後面接的是 print，會印出 null)
        return value

    def close(self):
        """
        關閉連線
        """
        if self.data_helper:
            self.data_helper.close()
            logger.info("--- [MongoSink] 連線已關閉 ---")


class DuplicateTransactionDetector(KeyedProcessFunction):
    """
    使用 Flink 內建 State TTL 來自動管理狀態過期的版本 -> 目前看不出效果，我還是有使用手動清理
    """
    def __init__(self, ttl_minutes=2, cleanup_query_entries=10, cleanup_interval_minutes=1):
        """
        初始化重複交易檢測器
        
        Args:
            ttl_minutes: 狀態保留時間（分鐘）
            cleanup_query_entries: 每處理多少條狀態後檢查過期
            cleanup_interval_minutes: 定期壓縮間隔（分鐘）
        """
        self.transaction_list_state = None
        self.ttl_minutes = ttl_minutes
        self.cleanup_query_entries = cleanup_query_entries
        self.cleanup_interval_minutes = cleanup_interval_minutes
        self.data_helper = None
    
    def open(self, runtime_context: RuntimeContext):
        """初始化狀態管理，並配置 TTL"""
        # 建立 TTL 設定
        ttl_config = StateTtlConfig.new_builder(Time.minutes(self.ttl_minutes)) \
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite) \
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired) \
            .cleanup_in_rocksdb_compact_filter(
                self.cleanup_query_entries, 
                Time.minutes(self.cleanup_interval_minutes)
            ) \
            .build()
        
        # 建立狀態描述符，並啟用 TTL
        transaction_list_descriptor = ListStateDescriptor("transactions", Types.STRING())
        transaction_list_descriptor.enable_time_to_live(ttl_config)

        # 因為 TTL 似乎是 Lazy Delete 的方式，目前我實驗的結果還是沒辦法讓他真的進行刪除，因此我還是設計了一段主動刪除的方式 
        # 只用來儲存 "定時自毀裝置" 的觸發時間
        timer_descriptor = ValueStateDescriptor("cleanup_timer_ts", Types.LONG())
        self.cleanup_timer_state = runtime_context.get_state(timer_descriptor)

        self.transaction_list_state = runtime_context.get_list_state(transaction_list_descriptor)
        logger.info(f"--- [2] open called for task: {runtime_context.get_task_name()} --- "
                   f"狀態已初始化並啟用 TTL (保留時間: {self.ttl_minutes}分鐘, "
                   f"清理間隔: {self.cleanup_interval_minutes}分鐘)")  
             
        # --- 初始化並連接 DataHelper ---
        self.data_helper = DataHelper()
        self.data_helper.connect()

    # --- [修改區塊] 批次業務規則檢查 ---
    def check_business_rules(self, customer_id, scenario="test1"):
        """
        【業務邏輯核心】
        使用 DataHelper 查詢特徵資料 (Profile)，並執行複合條件檢查：
        條件：(is_vip == True) AND (age > 50)
        """
        # 1. 獲取客戶畫像 (Profile)
        # 底層會自動處理 Redis 版本切換 (Pointer -> Data Key)
        profile = self.data_helper.get_customer_profile(customer_id, scenario)

        if not profile:
            # 不在名單中 (或資料尚未同步)，直接忽略
            return False

        # 2. 取出特徵值
        is_vip = profile.get('is_high_asset', False)
        age = profile.get('age', 0)

        # 3. 進行條件判斷
        if is_vip:
            if age > 50:
                # 條件完全符合：VIP 且 年齡大於 50 -> 觸發告警
                logger.info(f" [條件符合] 客戶 {customer_id} 是 VIP 且年齡 {age} > 50")
                return True
            else:
                # 部分符合：是 VIP 但年齡太小 -> 僅記錄日誌 (Log)，不觸發告警
                # 根據您的需求，這類資訊需要被記錄下來
                logger.warning(
                    f" [業務紀錄] 客戶 {customer_id} 是 VIP，但年齡 {age} 不足 50 (Scenario: {scenario})"
                )
                return False
        else:
            # 如果在名單中但 is_high_asset 為 false
            return False
    # --- [修改區塊結束] ---


    # --- [修改區塊] Event Stream 處理 ---
    def process_element(self, value, ctx: 'KeyedProcessFunction.Context'):
        """
        Event Stream 處理
        處理每筆交易，需要手動清理過期狀態
        """
        # 獲取當前處理時間 (使用 Flink 的方式)
        processing_time_ms = ctx.timer_service().current_processing_time()

        current_tx_data = json.loads(value)
        # 獲取當前交易的事件時間戳 (毫秒)
        current_timestamp_ms = current_tx_data['timestamp']

        latency_ms = processing_time_ms - current_timestamp_ms
        # 4. [新增] 換算成秒 (保留 3 位小數)
        latency_seconds = round(latency_ms / 1000.0, 3)

        # Flink 會自動只返回未過期的交易
        transactions_from_state = list(self.transaction_list_state.get())
        transactions_from_state.append(value)

        # 根據 "事件時間" 手動篩選出真正符合1分鐘窗口的交易
        one_minute_in_ms = 1 * 60 * 1000
        
        recent_transactions = []
        for trans_json in transactions_from_state:
            trans = json.loads(trans_json)
            # 以當前交易的事件時間為基準，篩選出一分鐘內的交易
            if current_timestamp_ms - trans['timestamp'] <= one_minute_in_ms:
                recent_transactions.append(trans)

        self.transaction_list_state.add(value)  # 將當前交易加入狀態
        

        # --- 結合兩個條件 ---
        # 邏輯：(短時間內刷兩筆) AND (符合 VIP 且 Age > 50)
        if len(recent_transactions) >= 2:
            logger.info(f" [條件符合] 客戶 {current_tx_data['customer_id']} 交易超過 2 次")
            should_trigger_alert = self.check_business_rules(current_tx_data['customer_id'], scenario="test1")
            if should_trigger_alert:
                # 觸發告警的邏輯
                alert = {
                    'alert_type': 'DUPLICATE_TRANSACTION_AT_SAME_MERCHANT',
                    'customer_id': current_tx_data['customer_id'],
                    'card_id': current_tx_data['card_id'],
                    'merchant': current_tx_data['merchant'],  # 因為已 key_by，所以 merchant 都相同
                    'latency_seconds': latency_seconds, # [使用] 直接填入剛剛算好的 latency_ms
                    'transaction_count': len(recent_transactions),
                    'time_window': f'時間窗口 1 分鐘 (事件時間)',
                    'alert_timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                    # 將事件時間和處理時間都記錄在告警中
                    'event_timestamp': datetime.fromtimestamp(current_timestamp_ms / 1000).strftime('%Y-%m-%d %H:%M:%S'),
                    'processing_timestamp': datetime.fromtimestamp(processing_time_ms / 1000).strftime('%Y-%m-%d %H:%M:%S'),
                    'transactions': sorted(recent_transactions, key=lambda x: x['timestamp'])
                }
                yield json.dumps(alert, ensure_ascii=False)
            else:
                logger.info(
                    f" [條件不符合] 客戶 {current_tx_data['customer_id']} 不符合批次資料 "
                    f"(處理延遲:{latency_seconds} 秒"
                )


        # 計算新的清理時間 (600 秒後) -> 這邊依據業務單位的時間處理
        # 例如:業務單位希望 24 小時之內有三筆重複的交易 就設定 24 小時候進行清理
        # 但是每一筆新的資料進來之後 就會重新計算 時間
        new_cleanup_time = processing_time_ms + 600000


        # 在註冊時 print Log
        print(f"[註冊計時器] Key: {ctx.get_current_key()}, "
              f"預計觸發時間: {datetime.fromtimestamp(new_cleanup_time / 1000)}")
        # ctx.timer_service().register_processing_time_timer(trigger_time)
        # 管理“定時自毀裝置”，確保沉睡 Key 能被清理
        
        # 獲取之前設定的舊計時器時間
        old_cleanup_time = self.cleanup_timer_state.value()

        # 如果存在舊計時器，先刪除它，確保只有一個生效
        if old_cleanup_time is not None:
            ctx.timer_service().delete_processing_time_timer(old_cleanup_time)

        # 註冊一個全新的計時器
        ctx.timer_service().register_processing_time_timer(new_cleanup_time)

        # 更新狀態，記下我們新設定的計時器時間
        self.cleanup_timer_state.update(new_cleanup_time)
    # --- [修改區塊結束] ---

    # 依據 Event 需要保留的時間長度
    def on_timer(self, timestamp, ctx: 'KeyedProcessFunction.OnTimerContext'):
        """
        計時器觸發時清理過期資料
        當前的 timestamp 是處理時間戳，如果某個 key 已經超過固定時間沒有新的交易，就觸發計時器清理
        """
        logger.info(f"--- [4] on_timer called for key: {ctx.get_current_key()} at time: {timestamp} --- 鬧鐘響了，開始清理")
        try:
            self.transaction_list_state.clear()
            self.cleanup_timer_state.clear()
            logger.debug(f"計時器清理完成")
        except Exception as e:
            logger.warning(f"計時器清理失敗: {e}")
        finally:
            yield from ()

# 美化輸出格式而已 不一定需要 
def alert_sink(alert_json):
    """告警輸出處理"""
    try:
        alert = json.loads(alert_json)
        
        print("=" * 60)
        print("🚨 信用卡重複交易告警 🚨")
        print("=" * 60)
        print(f"客戶ID: {alert['customer_id']}")
        print(f"信用卡: {alert['card_id']}")
        print(f"交易次數: {alert['transaction_count']}")
        print(f"延遲: {alert['latency_seconds']}")
        print(f"時間窗口: {alert['time_window']}")
        print(f"告警時間: {alert['alert_timestamp']}")
        print(f"交易詳情:")
        
        for i, trans in enumerate(alert['transactions'], 1):
            trans_time = datetime.fromtimestamp(trans['timestamp']/1000).strftime('%H:%M:%S')
            print(f"  {i}. {trans_time} - {trans['merchant']} - NT${trans['amount']}")
        
        print("=" * 60)
        print()
    except Exception as e:
        logger.error(f"告警輸出失敗: {e}")

# 依據 Event 的分組方式，以此情境為例，為同一張卡，同一個消費地點 (應該是可以再加上消費金額，但是我為了測試複雜度，所以把消費金額的判斷方式放入到 process_element)
def select_key_by_card_and_merchant(transaction_json: str):
    """
    鍵選擇器：解析 JSON 並回傳 (card_id, merchant) 的元組作為複合鍵。
    """
    data = json.loads(transaction_json)
    return (data['card_id'], data['merchant'])


def main():
    # 建立執行環境
    config = Configuration()
    
    # 在設定檔中指定 JobManager 的 REST API 位址和埠號
    config.set_string("rest.address", "jobmanager")
    config.set_integer("rest.port", 8081)
    
    # 將設定檔傳入 get_execution_environment() 來建立遠端環境
    env = StreamExecutionEnvironment.get_execution_environment(config)

    config.set_string("state.backend", "rocksdb")

    # 啟用增量 Checkpoint，這對大狀態的效能至關重要
    config.set_boolean("state.backend.incremental", True)
    
    # 依據需求可以增加數字，如果覺得效能不好，就往上調整，須配合 Kafka 的 Partition 數量
    env.set_parallelism(4)

    # 設定 Checkpoint
    env.enable_checkpointing(10000)
    logger.info("Checkpoint 已啟用")


    logger.info("正在設定 Kafka")
    
    # 建立 KafkaSource
    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers("kafka:29092") \
        .set_topics("credit-card-transactions") \
        .set_group_id("flink-duplicate-detector-group") \
        .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    # 將 Source 加入環境，並在同一步驟中設定浮水印策略
    data_stream = env.from_source(
        source=kafka_source,
        watermark_strategy=WatermarkStrategy
            .for_monotonous_timestamps()
            .with_timestamp_assigner(lambda event, timestamp: json.loads(event)['timestamp']),
        source_name="Kafka Source"
    )
    
    logger.info("Kafka 設定完成")


    # 按信用卡ID分組並檢測重複交易
    alert_stream = data_stream \
        .key_by(select_key_by_card_and_merchant) \
        .process(DuplicateTransactionDetector(), output_type=Types.STRING())
        # .key_by(lambda transaction: json.loads(transaction)['card_id']) \


    # --- 設定 Kafka Sink ---
    # 定義要寫入的 Topic 名稱，例如 "high-risk-alerts"
    output_topic = "high-risk-alerts"

    kafka_sink = KafkaSink.builder() \
        .set_bootstrap_servers("kafka:29092") \
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
                .set_topic(output_topic)
                .set_value_serialization_schema(SimpleStringSchema())
                .build()
        ) \
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE) \
        .build()


    # 輸出告警到控制台
    # alert_stream.print()

    # 輸出告警，美化過後的資料格式
    # alert_stream.map(alert_sink)
    # 2. 寫入 Kafka
    alert_stream.sink_to(kafka_sink)
    
    
    # 寫入 Mongodb 給其他版位，call API
    mongo_stream = alert_stream.map(MongoSink()).name("MongoDB Writer")
    
    # 這裡接 print()，它會把 MongoSink 回傳的 value 印到 TaskManager log，
    # 剛好也可以當作 "MongoDB 寫入成功" 的 Log 紀錄。
    # mongo_stream.print()

    # 執行作業
    logger.info("開始執行信用卡重複刷卡監控系統...")
    env.execute("信用卡重複刷卡監控系統 (KafkaSource)")


if __name__ == "__main__":
    main()