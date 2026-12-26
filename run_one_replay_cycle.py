#!/usr/bin/env python3
"""
Şekil 5 için: Tek bir replay cycle çalıştırır, txn_sql_004_FRAUD_ADAYI gönderilir.
fraud_service çalışırken bu script'i çalıştır; fraud terminalinde FRAUD ALARM görünecek.
"""
import time
import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
)

TOPIC = 'payment-transactions'
DATA_FILE = 'real_transactions.json'

def main():
    with open(DATA_FILE) as f:
        transactions = json.load(f)
    print(f"📤 Sending {len(transactions)} transactions (3 sec between each)...\n")
    for txn in transactions:
        txn['timestamp'] = time.time()
        tid = txn['transaction_id']
        producer.send(TOPIC, value=txn)
        print(f"✉️  Sent: {tid}")
        if tid == "txn_sql_004_FRAUD_ADAYI":
            print("   ^^^ FRAUD ADAYI — fraud_service terminalinde FRAUD ALARM göreceksin, ekran görüntüsü al!")
        time.sleep(3)
    producer.close()
    print("\n✅ Cycle tamamlandı. fraud_service terminalindeki FRAUD ALARM çıktısının ekran görüntüsünü al.")

if __name__ == "__main__":
    main()
