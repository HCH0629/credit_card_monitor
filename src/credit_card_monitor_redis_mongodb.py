
import json
from datetime import datetime
import logging
from pyflink.common import WatermarkStrategy, Types, SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ListStateDescriptor, StateTtlConfig, ValueStateDescriptor
from pyflink.common.typeinfo import Types
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.configuration import Configuration
from pyflink.common.time import Time
from pymongo.errors import ConnectionFailure

# --- 修改點 1: 匯入新的 DataHelper ---
from data_helper_redis_mongodb import DataHelper

# 定義 Redis Key 常數 (現在放在業務端)
REDIS_VIP_KEY = "VIP:LIVE"

# 設定日誌
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class CreditCardTransaction:
    def __init__(self, card_id, customer_id, amount, merchant, timestamp):
        self.card_id = card_id
        self.customer_id = customer_id
        self.amount = amount
        self.merchant = merchant
        self.timestamp = timestamp
    
    def to_dict(self):
        return {
            'card_id': self.card_id,
            'customer_id': self.customer_id,
            'amount': self.amount,
            'merchant': self.merchant,
            'timestamp': self.timestamp
        }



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

    def check_is_vip(self, customer_id):
        """
        【業務邏輯】判斷是否為高資產客戶
        查詢順序：Local Cache -> Redis -> MongoDB (Fallback)
        """
        cache_key = f"is_vip:{customer_id}"
        
        # Level 1: Local Cache
        cached_result = self.data_helper.get_from_local_cache(cache_key)
        if cached_result is not None:
            return cached_result

        redis_client = self.data_helper.get_redis_client()
        
        # Level 2: Redis
        if redis_client:
            try:
                is_vip = redis_client.sismember(REDIS_VIP_KEY, customer_id)
                if is_vip:
                    self.data_helper.set_local_cache(cache_key, True)
                    return True
                else:
                    # Redis 運作正常但查無資料 => 認定不是 VIP
                    self.data_helper.set_local_cache(cache_key, False)
                    return False
            except Exception as e:
                logger.warning(f"Redis 查詢異常，準備降級到 MongoDB: {e}")
        
        # Level 3: MongoDB (Fallback)
        if self.mongo_collection:
            try:
                doc = self.mongo_collection.find_one(
                    {"customer_id": customer_id, "is_high_asset": True},
                    {"_id": 1}
                )
                is_vip = (doc is not None)
                self.data_helper.set_local_cache(cache_key, is_vip)
                return is_vip
            except Exception as e:
                logger.error(f"MongoDB 查詢失敗: {e}")

        return False


    def process_element(self, value, ctx: 'KeyedProcessFunction.Context'):
        """
        處理每筆交易，需要手動清理過期狀態
        """
        # 獲取當前處理時間 (使用 Flink 的方式)
        processing_time_ms = ctx.timer_service().current_processing_time()

        current_tx_data = json.loads(value)
        # 獲取當前交易的事件時間戳 (毫秒)
        current_timestamp_ms = current_tx_data['timestamp']
        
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

        # --- 使用 Helper 進行查詢 ---
        # 這裡重複使用 open() 時建立的連線，不會重新連線
        is_vip = self.check_is_vip(current_tx_data['customer_id'])

        # --- 修改：結合兩個條件 ---
        if len(recent_transactions) >= 2 and is_vip:
            # 觸發告警的邏輯
            alert = {
                'alert_type': 'DUPLICATE_TRANSACTION_AT_SAME_MERCHANT',
                'customer_id': current_tx_data['customer_id'],
                'card_id': current_tx_data['card_id'],
                'merchant': current_tx_data['merchant'],  # 因為已 key_by，所以 merchant 都相同
                'transaction_count': len(recent_transactions),
                'time_window': f'時間窗口 1 分鐘 (事件時間)',
                'alert_timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                # 將事件時間和處理時間都記錄在告警中
                'event_timestamp': datetime.fromtimestamp(current_timestamp_ms / 1000).strftime('%Y-%m-%d %H:%M:%S'),
                'processing_timestamp': datetime.fromtimestamp(processing_time_ms / 1000).strftime('%Y-%m-%d %H:%M:%S'),
                'transactions': sorted(recent_transactions, key=lambda x: x['timestamp'])
            }
            yield json.dumps(alert, ensure_ascii=False)



        # 計算新的清理時間 (1 秒後)
        new_cleanup_time = processing_time_ms + 1000


        # 在註冊時打印出 Log
        print(f"⏰ [註冊計時器] Key: {ctx.get_current_key()}, "
              f"預計觸發時間: {datetime.fromtimestamp(new_cleanup_time / 1000)}")
        # ctx.timer_service().register_processing_time_timer(trigger_time)
        # 管理“定時自毀裝置”，確保沉睡 Key 能被清理 ---
        
        # 獲取之前設定的舊計時器時間
        old_cleanup_time = self.cleanup_timer_state.value()

        # 如果存在舊計時器，先刪除它，確保只有一個生效
        if old_cleanup_time is not None:
            ctx.timer_service().delete_processing_time_timer(old_cleanup_time)

        # 註冊一個全新的計時器
        ctx.timer_service().register_processing_time_timer(new_cleanup_time)

        # 更新狀態，記下我們新設定的計時器時間
        self.cleanup_timer_state.update(new_cleanup_time)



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
    env.set_parallelism(2)

    # 設定 Checkpoint
    env.enable_checkpointing(10000)
    logger.info("Checkpoint 已啟用")


    logger.info("正在設定 Kafka")
    
    # 1. 建立 KafkaSource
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
    
    # 輸出告警到控制台
    # alert_stream.print()
    # 輸出告警
    alert_stream.map(alert_sink)
    
    # 執行作業
    logger.info("開始執行信用卡重複刷卡監控系統...")
    env.execute("信用卡重複刷卡監控系統 (KafkaSource)")


if __name__ == "__main__":
    main()