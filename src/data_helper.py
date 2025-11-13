# 檔名: /app/src/data_helper.py
import redis
import pymongo
import os
import logging
from cachetools import TTLCache

logger = logging.getLogger(__name__)

# Flink 永遠只讀取這個 Key，它背後的資料由同步腳本負責原子性更新
REDIS_LIVE_KEY = "VIP:LIVE"

class DataHelper:
    """
    資料查詢助手：整合了本地快取、Redis 快取與 MongoDB 回源查詢。
    """
    def __init__(self):
        self.redis_client = None
        self.mongo_client = None
        self.mongo_collection = None
        # 第一層防護：本地快取 (擋住極短時間內的重複查詢，減輕網路壓力)
        # 最多存 10000 筆，每筆資料存活 60 秒
        self.local_cache = TTLCache(maxsize=10000, ttl=60)

    def connect(self):
        """在 Flink open() 時呼叫，建立所有必要的連線"""
        # 1. 連接 Redis
        redis_host = os.environ.get("REDIS_HOST", "redis")
        redis_port = int(os.environ.get("REDIS_PORT", 6379))
        try:
            # 使用 ConnectionPool 是最佳實踐
            pool = redis.ConnectionPool(host=redis_host, port=redis_port, db=0, decode_responses=True)
            self.redis_client = redis.Redis(connection_pool=pool)
            self.redis_client.ping()
            logger.info(f"--- [DataHelper] Redis 連線成功 ({redis_host}:{redis_port}) ---")
        except Exception as e:
            logger.error(f"--- [DataHelper] Redis 連線失敗: {e} ---")

        # 2. 連接 MongoDB (作為備援)
        mongo_uri = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/")
        try:
            self.mongo_client = pymongo.MongoClient(mongo_uri, serverSelectionTimeoutMS=3000)
            self.mongo_client.admin.command('ping')
            self.mongo_collection = self.mongo_client["customer_database"]["high_asset_customers"]
            logger.info("--- [DataHelper] MongoDB 連線成功 ---")
        except Exception as e:
            logger.error(f"--- [DataHelper] MongoDB 連線失敗: {e} ---")

    def is_high_asset_customer(self, customer_id):
        """
        核心查詢邏輯：Local Cache -> Redis -> MongoDB
        """
        # Level 1: 查詢本地記憶體快取
        if customer_id in self.local_cache:
            return self.local_cache[customer_id]

        # Level 2: 查詢 Redis (速度極快，資料由每日腳本同步)
        if self.redis_client:
            try:
                # SISMEMBER: 檢查是否為 VIP 集合成員
                is_vip = self.redis_client.sismember(REDIS_LIVE_KEY, customer_id)
                if is_vip:
                    self.local_cache[customer_id] = True # 寫入本地快取
                    return True
                # 如果 Redis 說不是，通常就真的不是 (因為是全量同步)。
                # 但為了防止"同步腳本掛掉太久導致資料過舊"，我們可以選擇是否要 Fallback 到 MongoDB。
                # 這裡我們選擇：如果 Redis 運作正常但找不到，就認定不是 VIP，不再查 Mongo (效能優先)。
                else:
                    self.local_cache[customer_id] = False
                    return False
            except Exception as e:
                logger.warning(f"Redis 查詢異常，準備降級到 MongoDB: {e}")
                # Redis 連線異常時，才 Fallback 到 MongoDB

        # Level 3: Fallback 查詢 MongoDB (只有當 Redis 掛掉時才用到)
        if self.mongo_collection:
            try:
                doc = self.mongo_collection.find_one(
                    {"customer_id": customer_id, "is_high_asset": True},
                    {"_id": 1}
                )
                is_vip = (doc is not None)
                self.local_cache[customer_id] = is_vip # 寫入本地快取
                return is_vip
            except Exception as e:
                logger.error(f"MongoDB 查詢失敗: {e}")
        
        return False # 所有查詢都失敗，預設回傳 False

    def close(self):
        """關閉所有連線"""
        if self.redis_client:
            try: self.redis_client.close()
            except: pass
        if self.mongo_client:
            try: self.mongo_client.close()
            except: pass