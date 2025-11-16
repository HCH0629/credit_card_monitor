import json
import random

data = []
# 產生 1 到 9999 的資料
for i in range(1, 10000):
    # 格式化 customer_id 為 CUST 接 5 位數字 (例如 CUST00001)
    customer_id = f"CUST{i:05d}"
    
    # 產生隨機的 ObjectId (24位元十六進位字串)
    oid = f"{random.getrandbits(96):024x}"
    
    # 隨機產生年齡 (範例設為 20-70 歲)
    age = random.randint(20, 70)
    
    record = {
        "_id": {
            "$oid": oid
        },
        "customer_id": customer_id,
        "is_high_asset": True, # 依照範例皆為 True
        "age": age,
        "scenario": "test1"
    }
    data.append(record)

# 寫入 JSON 檔案
with open('generated_customers.json', 'w', encoding='utf-8') as f:
    json.dump(data, f, indent=2)