#!/usr/bin/env python3
"""
block_latency.py
================
Tespit-ve-engelleme gecikmesi: yüksek riskli tek bir işlemin Kafka'ya gönderilmesinden,
Fraud Service'in bunu işleyip kullanıcıyı OPA kara listesine (PUT) eklemesine ve bu kaydın
OPA'da görünür olmasına kadar geçen uçtan uca süre. Her tekrarda yeni bir kullanıcı kullanılır.
Ön koşul: docker-compose altyapısı ve fraud_service.py çalışıyor olmalı.
"""
import json, statistics as st, sys, time
import requests
from kafka import KafkaProducer

N = int(sys.argv[1]) if len(sys.argv) > 1 else 40
OUT = sys.argv[2] if len(sys.argv) > 2 else None
BLK = "http://localhost:8181/v1/data/fintech/blocked_users"
p = KafkaProducer(bootstrap_servers=["localhost:9092"], value_serializer=lambda x: json.dumps(x).encode())
s = requests.Session(); s.put(BLK, json={}, timeout=2)
res = []
for i in range(N):
    uid = 800000 + i
    txn = {"transaction_id": f"blocklat_{i}", "user_id": uid, "amount": 12000.0, "currency": "GBP", "is_3d_secure": False,
           "bank": "banka_a", "basket_item_count": 2, "client_ip": "52.103.28.201", "timestamp": time.time()}
    t0 = time.perf_counter(); p.send("payment-transactions", value=txn); p.flush()
    t_ack = time.perf_counter()
    seen = None
    while time.perf_counter() - t0 < 3.0:
        r = s.get(f"{BLK}/{uid}", timeout=1).json()
        if r.get("result"):
            seen = time.perf_counter(); break
        time.sleep(0.002)
    res.append(((seen - t0) * 1000) if seen else None)
    time.sleep(0.3)
ok = sorted(x for x in res if x is not None)
out = {"n": N, "basarili": len(ok), "ort_ms": round(st.mean(ok), 1), "sd_ms": round(st.pstdev(ok), 1), "p50_ms": round(ok[len(ok)//2], 1),
       "p95_ms": round(ok[int(len(ok)*.95)], 1), "maks_ms": round(ok[-1], 1), "min_ms": round(ok[0], 1)}
s.put(BLK, json={}, timeout=2); print(json.dumps(out, ensure_ascii=False, indent=1))
if OUT: json.dump(out, open(OUT, "w", encoding="utf8"), ensure_ascii=False, indent=1)
