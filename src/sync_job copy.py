import pymongo
import redis
import os
import time
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# 線上正在使用的 Key
LIVE_KEY = "VIP:LIVE"

def sync_data():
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

        # 2. 準備一個帶有時間戳記的臨時 Key
        # 例如: VIP:TEMP:1730960000
        temp_key = f"VIP:TEMP:{int(time.time())}"
        logger.info(f"開始同步，臨時 Key 為: {temp_key}")

        # 3. 從 MongoDB 讀取所有 VIP 並寫入臨時 Key
        # 使用 cursor 批次讀取，避免記憶體爆掉
        cursor = collection.find({"is_high_asset": True}, {"customer_id": 1})
        
        count = 0
        pipeline = redis_client.pipeline()
        for doc in cursor:
            # 將每個 VIP ID 加入臨時 Set
            pipeline.sadd(temp_key, doc['customer_id'])
            count += 1
            # 每 5000 筆批次寫入一次 Redis，提高效能
            if count % 5000 == 0:
                pipeline.execute()
                logger.info(f"已載入 {count} 筆...")
        
        pipeline.execute() # 寫入剩餘的資料
        logger.info(f"MongoDB 讀取完畢，共 {count} 筆 VIP。")

        if count == 0:
            logger.warning("警告：MongoDB 中沒有 VIP 資料！請確認是否正確。")
            # 這裡可以加入防呆機制：如果資料量異常少，可能選擇不更新
            # return 

        # 4. [關鍵時刻] 原子切換 (Atomic Swap)
        # RENAME 指令會瞬間把 temp_key 改名為 LIVE_KEY
        # 如果 LIVE_KEY 已經存在，它會被「原子性地」覆蓋，沒有中間狀態
        logger.info(f"正在執行原子切換: {temp_key} -> {LIVE_KEY}")
        redis_client.rename(temp_key, LIVE_KEY)
        
        logger.info("✅ 同步成功！Redis 資料已更新且無空窗期。")

    except Exception as e:
        logger.error(f"❌ 同步失敗: {e}")
        # 失敗時，臨時 Key 可能殘留，可以設定 TTL 讓它自動過期
        # if redis_client and temp_key:
        #     redis_client.expire(temp_key, 3600) 
    finally:
        if mongo_client: mongo_client.close()
        if redis_client: redis_client.close()

if __name__ == "__main__":
    sync_data()