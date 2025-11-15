# 檔名: data_helper.py
import redis
import os
import logging
from cachetools import TTLCache

logger = logging.getLogger(__name__)

# --- 名單的 Key 定義 ---
LIST_KEYS = {
    "vip": "list:vip",
    "high_value": "list:high_value",
    "blacklist": "list:blacklist"
}

class DataHelper:
    def __init__(self):
        self.redis_client = None
        # 我們為每種名單建立一個本地快取 (Local Cache)，擋住短時間的重複查詢
        self.caches = {
            "vip": TTLCache(maxsize=10000, ttl=60),
            "high_value": TTLCache(maxsize=10000, ttl=60),
            "blacklist": TTLCache(maxsize=10000, ttl=60)
        }

    def connect(self):
        redis_host = os.environ.get("REDIS_HOST", "redis")
        redis_port = int(os.environ.get("REDIS_PORT", 6379))
        try:
            pool = redis.ConnectionPool(host=redis_host, port=redis_port, db=0, decode_responses=True)
            self.redis_client = redis.Redis(connection_pool=pool)
            self.redis_client.ping()
            logger.info(f"--- Redis ({redis_host}:{redis_port}) 連線成功 ---")
        except Exception as e:
            logger.error(f"--- Redis 連線失敗: {e} ---")

    def _check_list(self, list_name: str, customer_id: str) -> bool:
        """
        通用的檢查邏輯 (Local Cache -> Redis)
        """
        # 1. 查本地快取
        cache = self.caches.get(list_name)
        if cache is not None and customer_id in cache:
            return cache[customer_id]

        # 2. 查 Redis
        if self.redis_client:
            try:
                key = LIST_KEYS[list_name]
                is_member = self.redis_client.sismember(key, customer_id)
                
                # 更新本地快取
                if cache is not None:
                    cache[customer_id] = is_member
                
                return is_member
            except Exception as e:
                logger.error(f"Redis 查詢 {list_name} 失敗: {e}")
                return False # 查詢失敗時，預設為 False
        
        return False

    # --- 提供給 Flink 主程式的清晰 API ---
    def is_vip(self, customer_id: str) -> bool:
        return self._check_list("vip", customer_id)

    def is_high_value(self, customer_id: str) -> bool:
        return self._check_list("high_value", customer_id)

    def is_blacklisted(self, customer_id: str) -> bool:
        return self._check_list("blacklist", customer_id)

    def close(self):
        if self.redis_client:
            self.redis_client.close()