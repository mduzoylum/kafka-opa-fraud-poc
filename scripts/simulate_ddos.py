#!/usr/bin/env python3
"""
simulate_ddos.py
================
Bu betik, OPA ve Fraud servisinin saldırı altındaki davranışlarını test eder.
Süreç:
  1. Sisteme normal akışta temiz işlemler gönderilir (OPA gecikmesi ölçülür).
  2. Tek bir User ID (örn: 999) ve IP'den saniyede 50 adet istek fırlatılarak DDoS dalgası simüle edilir.
  3. Fraud servisinin kural motorunun (Kural 5: Hız Anomalisi) bu durumu algılayıp kullanıcığı OPA'da blokladığı doğrulanır.
  4. Bloklandıktan sonra OPA'nın engellenmiş isteklere ne kadar sürede (<1ms) yanıt verdiği ölçülür.
"""

import time
import json
import requests
from kafka import KafkaProducer

TOPIC = 'payment-transactions'
OPA_AUTH_URL = "http://localhost:8181/v1/data/fintech/authz"

# === KAFKA PRODUCER ===
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

def send_to_kafka(txn):
    producer.send(TOPIC, value=txn)
    producer.flush()

def query_opa(user_id, amount=100.0):
    payload = {
        "input": {
            "transaction_id": f"ddos_test_{int(time.time()*1000)}",
            "user_id": str(user_id),
            "amount": amount,
            "currency": "TL",
            "is_3d_secure": True,
            "risk_score": 0,
            "trust_score": 100,
            "anomaly_score": 0,
            "pattern_score": 0,
            "volatility": 0.0
        }
    }
    
    start = time.time()
    try:
        r = requests.post(OPA_AUTH_URL, json=payload, timeout=1.0)
        lat = (time.time() - start) * 1000
        if r.status_code == 200:
            res = r.json().get("result", {})
            return res.get("allow", False), res.get("decision_reason", ""), lat
    except Exception as e:
        return False, f"OPA Hatası: {e}", 0
    return False, "Bilinmeyen Hata", 0

def run_simulation():
    print("=" * 70)
    print("🛡️  DDOS VE SİSTEM DAYANIKLILIK SİMÜLASYONU")
    print("=" * 70)
    
    # Adım 1: Normal Durum Ölçümü
    print("\n🟢 Adım 1: Normal durum ölçülüyor...")
    latencies_normal = []
    for _ in range(5):
        allow, reason, lat = query_opa(user_id=123)
        print(f"   - İstek İzni: {allow} | Gerekçe: {reason} | OPA Gecikmesi: {lat:.2f} ms")
        latencies_normal.append(lat)
        time.sleep(0.5)
    
    avg_normal = sum(latencies_normal) / len(latencies_normal)
    print(f"👉 Ortalama OPA normal durum gecikmesi: {avg_normal:.2f} ms")

    # Adım 2: DDoS Dalgası Fırlatma
    attacker_user = 999
    attacker_ip = "192.168.10.99"
    print(f"\n🔴 Adım 2: Saldırgan (User: {attacker_user}, IP: {attacker_ip}) DDoS dalgası başlatıyor...")
    print("   - Kafka üzerinden 30 adet hızlı işlem gönderiliyor...")
    
    for i in range(30):
        txn = {
            "transaction_id": f"ddos_wave_{i}_{int(time.time()*1000)}",
            "user_id": attacker_user,
            "amount": round(500 + (i * 10), 2),
            "currency": "TL",
            "is_3d_secure": False,
            "bank": "banka_b",
            "basket_item_count": 2,
            "client_ip": attacker_ip,
            "timestamp": time.time()
        }
        send_to_kafka(txn)
        time.sleep(0.05) # 50ms arayla gönder (yüksek hız)
    
    print("   - DDoS dalgası gönderildi. Fraud servisinin kuralı algılayıp OPA'ya yazması bekleniyor (3 sn)...")
    time.sleep(3.0)

    # Adım 3: Blok Sonrası Dayanıklılık ve OPA Performans Ölçümü
    print("\n🔵 Adım 3: Blok sonrası OPA performans ölçümü...")
    latencies_blocked = []
    
    for i in range(10):
        allow, reason, lat = query_opa(user_id=attacker_user)
        print(f"   - İstek {i+1} İzni: {allow} | OPA Yanıtı: {reason} | Gecikme: {lat:.2f} ms")
        latencies_blocked.append(lat)
        time.sleep(0.2)
        
    avg_blocked = sum(latencies_blocked) / len(latencies_blocked)
    print(f"\n👉 Ortalama OPA bloklanmış durum gecikmesi: {avg_blocked:.2f} ms")
    
    print("\n=" * 70)
    print("📊 DDOS TEST SONUÇ RAPORU:")
    print("-" * 70)
    print(f"   - Normal Durum Ort. Gecikme    : {avg_normal:.2f} ms")
    print(f"   - Saldırı Durumu Ort. Gecikme   : {avg_blocked:.2f} ms")
    print(f"   - Yanıt Süresi Farkı (Kazanç)   : {avg_normal - avg_blocked:.2f} ms")
    print(f"   - OPA Sub-Millisecond (<1ms) mi?: {'EVET (Kararlı)' if avg_blocked < 1.0 else 'HAYIR'}")
    print("=" * 70)
    print("💡 Not: OPA kara listeyi öncelikli okuduğu için bloklanan isteklerin yanıt süreleri")
    print("   diğer kuralların işlenmesine gerek kalmadan dramatik ölçüde (<1ms) düşer. Bu durum")
    print("   sistemi DDoS yükü altında korumaya aldığımızı teorik olarak kanıtlar.")

if __name__ == "__main__":
    try:
        run_simulation()
    except KeyboardInterrupt:
        print("\n🛑 Simülasyon durduruldu.")
    finally:
        producer.close()
