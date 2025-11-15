import pymongo
import redis
import os
import time
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def sync_scenario_data(target_scenario="test1"):
    """
    針對特定 scenario 進行全量同步
    """
    mongo_client = None
    redis_client = None
    try:
        # 1. 建立連線
        mongo_uri = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/")
        mongo_client = pymongo.MongoClient(mongo_uri)
        db = mongo_client["customer_database"]
        collection = db["high_asset_customers"]

        redis_host = os.environ.get("REDIS_HOST", "redis")
        redis_client = redis.Redis(host=redis_host, port=6379, decode_responses=True)

        # 2. 產生一個新的版本號 (使用當前時間戳)
        new_version = int(time.time())
        # 資料實際儲存的 Hash Key 前綴 (例如: DATA:test1:1731655200)
        # 我們會把 user_id 接在後面變成真正的 Key: "DATA:test1:1731655200:CUST001"
        new_data_prefix = f"DATA:{target_scenario}:{new_version}"
        
        logger.info(f"開始同步 Scenario: {target_scenario}, 新版本號: {new_version}")

        # 3. 從 MongoDB 讀取該 Scenario 的所有資料
        cursor = collection.find({"scenario": target_scenario}, {"customer_id": 1, "age": 1, "is_high_asset": 1})
        
        count = 0
        pipeline = redis_client.pipeline()
        
        # 設定 TTL (例如 48 小時)，確保舊版本最終會被清除，不會無限佔用記憶體
        # 這個時間只要比您 "最長的批次計算間隔" 長即可
        ttl_seconds = 48 * 60 * 60 

        for doc in cursor:
            c_id = doc.get('customer_id')
            
            # 組合出這個 User 在這個版本下的專屬 Key
            # Key 格式: "DATA:{scenario}:{version}:{customer_id}"
            user_key = f"{new_data_prefix}:{c_id}"
            
            mapping = {
                "is_vip": "1" if doc.get('is_high_asset') else "0",
                "age": str(doc.get('age', 0))
            }
            
            pipeline.hset(user_key, mapping=mapping)
            pipeline.expire(user_key, ttl_seconds)
            
            count += 1
            if count % 5000 == 0:
                pipeline.execute()
                logger.info(f"已寫入 {count} 筆...")
        
        pipeline.execute()
        logger.info(f"資料寫入完畢，共 {count} 筆。準備切換版本...")

        if count == 0:
            logger.warning(f"警告：Scenario {target_scenario} 沒有資料！取消切換。")
            return

        # 4. [關鍵] 更新「版本指標 Key」
        # 這個 Key (例如 "VERSION:test1") 永遠只存 "最新的版本號"
        # Flink 讀取時，先讀這個 Key 拿到版本號，再去讀對應的 Data Key
        version_pointer_key = f"VERSION:{target_scenario}"
        redis_client.set(version_pointer_key, new_data_prefix)
        
        logger.info(f"✅ 切換成功！Scenario '{target_scenario}' 現在指向新版本: {new_data_prefix}")

        # (可選) 可以在這裡寫一段程式碼去刪除 "上一個版本" 的資料，或者依賴 TTL 自動過期

    except Exception as e:
        logger.error(f"❌ 同步失敗: {e}")
    finally:
        if mongo_client: mongo_client.close()
        if redis_client: redis_client.close()

if __name__ == "__main__":
    # 您可以傳入不同的 scenario 參數
    sync_scenario_data(target_scenario="test1")