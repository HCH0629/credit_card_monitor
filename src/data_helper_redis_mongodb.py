import redis
import pymongo
import os
import logging
from cachetools import TTLCache

logger = logging.getLogger(__name__)

class DataHelper:
    """
    通用資料存取助手：只負責連線管理與基礎查詢，不包含特定業務邏輯。
    """
    def __init__(self):
        self.redis_client = None
        self.mongo_client = None
        # 通用本地快取：Key 建議設計為 "namespace:id"，例如 "is_vip:12345"
        self.local_cache = TTLCache(maxsize=10000, ttl=60)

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

    def get_redis_client(self):
        """回傳 Redis 客戶端實例，讓業務端自行呼叫指令"""
        return self.redis_client

    def get_mongo_collection(self, db_name, collection_name):
        """回傳指定的 MongoDB Collection"""
        if self.mongo_client:
            return self.mongo_client[db_name][collection_name]
        return None

    def get_from_local_cache(self, key):
        return self.local_cache.get(key)

    def set_local_cache(self, key, value):
        self.local_cache[key] = value

    def close(self):
        if self.redis_client:
            try: self.redis_client.close()
            except: pass
        if self.mongo_client:
            try: self.mongo_client.close()
            except: pass