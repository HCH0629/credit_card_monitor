# Apache Flink 信用卡監控系統部署指南

## 專案結構
```
flink-credit-monitor/
├── docker-compose.yml
├── requirements.txt
├── src/
│   ├── credit_card_monitor.py
│   └── kafka_producer.py
├── flink-checkpoints/
└── flink-savepoints/
```

## 核心功能

- **即時串流處理**: 使用 Apache Flink 處理來自 Kafka 的即時交易資料。
- **盜刷偵測邏輯**: 偵測**同一張信用卡**在**同一間商店**於 **5 分鐘內**發生 **2 次或以上**的交易。
- **高效率狀態管理**:
    - 使用 **RocksDB** 作為狀態後端，支援大規模狀態儲存並具備容錯能力。
    - 使用 **on_timer** 主動清理過期狀態。
    - 同時搭配 Flink 內建的 **State TTL (Time-To-Live)** 機制，被動清理過期狀態。
- **容器化部署**: 所有服務 (Kafka, Zookeeper, Flink Cluster, Python App)皆透過 `docker-compose.yml` 進行管理，實現一鍵啟動。

## 1. 環境準備

### 安裝 Docker Desktop
請確保您的系統已安裝 Docker Desktop 並正在運行。

## 2. 部署步驟

### 步驟 1: 建立檔案
將上述提供的程式碼分別儲存到對應的檔案中：
- `docker-compose.yml` - Docker Compose 設定
- `requirements.txt` - Python 依賴
- `src/credit_card_monitor.py` - 主要監控程式
- `src/kafka_producer.py` - 測試資料產生器


### 步驟 2: 啟動服務
```bash
# 啟動所有服務
docker-compose up -d

# 檢查服務狀態
docker ps
```

### 步驟 3: 進入開發環境
```bash
# 進入 Python 容器
docker-compose exec flink-credit-monitor bash

# 進入 Python 容器執行以下語法
/opt/flink/bin/flink run -d \
    -m jobmanager:8081 \
    -py /app/src/credit_card_monitor.py \
    -D state.backend=rocksdb \
    -D state.checkpoints.dir=file:///tmp/flink-checkpoints \
    -D state.backend.incremental=true \
    -D execution.checkpointing.unaligned=true \
    -D taskmanager.memory.managed.fraction=0.6 \
    -D state.backend.rocksdb.thread.num=4 \
    -D state.backend.rocksdb.writebuffer.size=128mb
```

### 手動執行 Kafka 產生假資料
```bash
# 進入容器
docker exec it flink-credit-monitor bash

# 執行資料產生器
python src/kafka_producer_singletest.py
python src/kafka_producer_stresspress.py --rate 100 --duration 120
```

## 4. 開發流程

### 修改程式碼
由於程式碼是透過 mount 掛載的，您可以直接在主機上修改：

1. 編輯 `src/credit_card_monitor.py`
2. 儲存檔案
3. 在容器中重新執行程式，變更會立即生效



## 5. 監控與管理

### Flink Web UI
瀏覽器開啟：http://localhost:8081
- 查看作業狀態
- 監控資源使用情況
- 管理 Checkpoints

### 查看日誌
```bash
# 查看 JobManager 日誌
docker logs jobmanager

# 查看 TaskManager 日誌
docker logs taskmanager

# 查看 Python 應用程式日誌
docker logs flink-credit-monitor
```

## 6. 系統特性

### 監控邏輯
- 檢測客戶在 5 分鐘內是否有重複刷卡行為
- 當同一張信用卡在 5 分鐘內刷卡 2 次或以上時觸發告警
- 使用 Flink 的狀態管理保存交易歷史

### 告警格式
```json
{
  "alert_type": "DUPLICATE_TRANSACTION",
  "customer_id": "CUST001",
  "card_id": "1234567890123456",
  "merchant": "merchant", 
  "transaction_count": 3,
  "time_window": "5_minutes",
  "alert_timestamp": "datetime.now().strftime('%Y-%m-%d %H:%M:%S')",
  "transactions": "sorted(recent_transactions, key=lambda x: x['timestamp'])"
}
```

## 7. 自訂設定

### 修改監控時間窗口
在 `credit_card_monitor.py` 中修改：
```python
# 將 5 分鐘改為其他時間（毫秒）
cutoff_time = current_time - (5 * 60 * 1000)  # 5分鐘
```

### 修改觸發條件
```python
# 修改觸發告警的交易次數
if len(valid_transactions) >= 2:  # 改為其他數值
```

### 連接真實 Kafka
取消註解 `credit_card_monitor.py` 中的 Kafka 連接程式碼：
```python
kafka_source = KafkaSource.builder() \
    .set_bootstrap_servers("kafka:29092") \
    .set_topics("credit-card-transactions") \
    .set_group_id("flink-consumer-group") \
    .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .build()
```

## 8. 停止服務
```bash
# 停止所有服務
docker-compose down

# 停止服務並清理資料
docker-compose down -v
```