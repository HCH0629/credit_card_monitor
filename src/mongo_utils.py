# 檔名: mongo_utils.py
import pymongo
import os
import logging
from pymongo.errors import ConnectionFailure, PyMongoError

# 設定模組級別的 logger
logger = logging.getLogger(__name__)

class MongoDBHelper:
    """
    專門負責 MongoDB 連線與查詢的輔助類別
    """
    def __init__(self):
        self.client = None
        self.db = None
        self.collection = None
        # 建議將這些設定也參數化或從環境變數讀取
        self.db_name = os.environ.get("MONGO_DB_NAME", "customer_database")
        self.collection_name = os.environ.get("MONGO_COLLECTION_NAME", "high_asset_customers")

    def connect(self):
        """建立連線 (應在 Flink 的 open() 中呼叫)"""
        # 從環境變數讀取連線字串，預設值設為 Docker 服務名稱 'mongo'
        mongo_uri = os.environ.get("MONGO_URI", "mongodb://root:example@mongodb:27017/")
        
        try:
            logger.info(f"正在嘗試連接 MongoDB: {mongo_uri.split('@')[-1]}") # 只記錄主機部分以保護密碼
            self.client = pymongo.MongoClient(
                mongo_uri, 
                serverSelectionTimeoutMS=5000, # 5秒連線超時
                connectTimeoutMS=5000,
                socketTimeoutMS=5000
            )
            # 強制執行一個輕量級指令來確認連線真的成功
            self.client.admin.command('ping')
            
            self.db = self.client[self.db_name]
            self.collection = self.db[self.collection_name]
            logger.info("--- MongoDB 連線成功建立 ---")
            return True
        except (ConnectionFailure, PyMongoError) as e:
            logger.error(f"--- MongoDB 連線失敗: {e} ---")
            self.client = None
            # 依據您的需求，這裡可以選擇 raise exception 讓 Flink 任務失敗重啟
            # raise e 
            return False

    def is_high_asset_customer(self, customer_id):
        """查詢是否為高資產客戶"""
        if self.collection is None:
            logger.warning("MongoDB 尚未連線，無法查詢")
            return False
            
        try:
            # 假設您的資料結構中有 'customer_id' 和 'is_high_asset' 欄位
            doc = self.collection.find_one(
                {"customer_id": customer_id, "is_high_asset": True},
                {"_id": 1} # 效能優化：只返回 _id 欄位就好，我們只關心是否存在
            )
            return doc is not None
        except PyMongoError as e:
            logger.error(f"查詢客戶 {customer_id} 失敗: {e}")
            return False

    def close(self):
        """關閉連線 (應在 Flink 的 close() 中呼叫)"""
        if self.client:
            logger.info("正在關閉 MongoDB 連線...")
            self.client.close()
            self.client = None