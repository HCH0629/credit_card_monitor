import redis
import pymongo
import os
import logging
from cachetools import TTLCache

logger = logging.getLogger(__name__)

class DataHelper:
    """
    通用資料存取助手：
    負責管理 Redis/Mongo 連線，並實作「版本化資料」的查詢邏輯。
    """
    def __init__(self):
        self.redis_client = None
        self.mongo_client = None
        
        # 1. 本地資料快取：存完整的 profile dict (TTL=60秒)
        # 避免短時間內重複查詢同一位客戶
        self.local_cache = TTLCache(maxsize=10000, ttl=60)
        
        # 2. 版本號快取：存 "目前的版本號前綴" (TTL=10秒)
        # 讓 Flink 在版本切換後，最多延遲 10 秒就能感知到新資料
        self.version_cache = TTLCache(maxsize=100, ttl=10)

    def connect(self):
        """建立 Redis 與 MongoDB 連線"""
        # 1. 連接 Redis
        redis_host = os.environ.get("REDIS_HOST", "redis")
        redis_port = int(os.environ.get("REDIS_PORT", 6379))
        try:
            pool = redis.ConnectionPool(host=redis_host, port=redis_port, db=0, decode_responses=True)
            self.redis_client = redis.Redis(connection_pool=pool)
            self.redis_client.ping()
            logger.info(f"--- [DataHelper] Redis 連線成功 ({redis_host}:{redis_port}) ---")
        except Exception as e:
            logger.error(f"--- [DataHelper] Redis 連線失敗: {e} ---")
            self.redis_client = None

        # 2. 連接 MongoDB
        mongo_uri = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/")
        try:
            self.mongo_client = pymongo.MongoClient(mongo_uri, serverSelectionTimeoutMS=3000)
            # 測試連線
            self.mongo_client.admin.command('ping')
            logger.info("--- [DataHelper] MongoDB 連線成功 ---")
        except Exception as e:
            logger.error(f"--- [DataHelper] MongoDB 連線失敗: {e} ---")
            self.mongo_client = None


    def get_mongo_collection(self, db_name, collection_name):
        """
        [新增回來的 Helper 方法]
        獲取指定的 MongoDB Collection 物件，供 Sink 寫入使用。
        """
        if self.mongo_client:
            return self.mongo_client[db_name][collection_name]
        return None
    
    
    def get_current_version_prefix(self, scenario):
        """
        獲取該 Scenario 當前最新的資料 Key 前綴 (例如 "DATA:test1:1731655200")
        """
        # 1. 先查本地快取 (減少對 Redis 的請求壓力)
        if scenario in self.version_cache:
            return self.version_cache[scenario]

        # 2. 查 Redis 的指標 Key "VERSION:{scenario}"
        if self.redis_client:
            try:
                version_pointer_key = f"VERSION:{scenario}"
                prefix = self.redis_client.get(version_pointer_key)
                if prefix:
                    self.version_cache[scenario] = prefix
                    return prefix
            except Exception as e:
                logger.warning(f"獲取版本號失敗: {e}")
        
        return None

    def get_customer_profile(self, customer_id, scenario):
        """
        【核心查詢邏輯】
        兩段式查詢：
        1. 取得該 Scenario 的最新版本前綴 (從 Version Pointer)
        2. 組合 Key (DATA:test1:v2:CUST001) 取得 Hash 資料
        """
        # 1. 查詢 Local Cache
        cache_key = f"profile:{scenario}:{customer_id}"
        if cache_key in self.local_cache:
            return self.local_cache[cache_key]

        profile = None

        # 2. 查詢 Redis
        if self.redis_client:
            # A. 獲取當前版本前綴
            prefix = self.get_current_version_prefix(scenario)
            
            if prefix:
                # B. 組合出真正的 User Key
                redis_key = f"{prefix}:{customer_id}"
                try:
                    # HGETALL 一次取出所有欄位 (age, is_vip)
                    data = self.redis_client.hgetall(redis_key)
                    if data:
                        # Redis 取出都是字串，需轉型別
                        profile = {
                            "is_high_asset": data.get("is_vip") == "1",
                            "age": int(data.get("age", 0))
                        }
                except Exception as e:
                    logger.warning(f"Redis 查詢失敗: {e}")

        # 3. MongoDB Fallback (只有 Redis 沒資料時才查)
        if not profile and self.mongo_client:
            try:
                collection = self.mongo_client["customer_database"]["high_asset_customers"]
                # 根據 customer_id 和 scenario 查詢
                doc = collection.find_one(
                    {"customer_id": customer_id, "scenario": scenario},
                    {"_id": 0, "is_high_asset": 1, "age": 1}
                )
                if doc:
                    profile = doc
            except Exception as e:
                logger.error(f"MongoDB 查詢失敗: {e}")
        
        # 4. 寫入快取 (若查無資料，可選擇快取 None 或空字典以防穿透)
        if profile:
            self.local_cache[cache_key] = profile
            
        return profile

    def close(self):
        if self.redis_client:
            try: self.redis_client.close()
            except: pass
        if self.mongo_client:
            try: self.mongo_client.close()
            except: pass