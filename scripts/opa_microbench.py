#!/usr/bin/env python3
"""
opa_microbench.py
=================
OPA'nın yüksüz koşullardaki istemci-tarafı yanıt sürelerini tekrarlı ölçer.

Ölçülenler (her biri n tekrar, tek iş parçacığı, requests.Session ile - Fraud Service ile aynı yol):
  1. Normal işlem kararı        : 20 kurallı politika, temiz işlem girdisi -> allow
  2. Riskli işlem kararı        : birden çok kuralı tetikleyen girdi
  3. Engelli kullanıcı kararı   : kara listedeki kullanıcı -> deny (kısa devre)
  4. Veri/politika güncelleme   : PUT /v1/data/fintech/blocked_users/{id} (Fraud Service'in engelleme çağrısı)
  5. Güncelleme-etki süresi     : PUT başlangıcından ilk 'deny' kararının alınmasına kadar geçen süre
                                  (servis yeniden başlatılmadan yaptırım = zero-deployment)
Çıktı: özet istatistikler (ort., std, p50, p95, p99, maks.) JSON olarak.
"""
import json, statistics as st, sys, time
import requests

OPA = "http://localhost:8181"
AUTH = f"{OPA}/v1/data/fintech/authz"
BLK = f"{OPA}/v1/data/fintech/blocked_users"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 500
OUT = sys.argv[2] if len(sys.argv) > 2 else None
s = requests.Session()

def normal(uid):
    return {"transaction_id": "bench", "user_id": str(uid), "amount": 250.0, "currency": "TL", "is_3d_secure": True,
            "bank": "banka_b", "tx_last_1m": 1, "hour": 14, "total_amount_5m": 250.0, "same_amount_repeat": False,
            "impossible_travel": False, "is_proxy_or_vpn": False, "country_mismatch": False, "user_tx_count": 5,
            "failed_attempts_1h": 0, "z_score": 0.4, "basket_item_count": 2, "fraction_anomaly": False,
            "users_on_ip_30m": 1, "distinct_banks_count": 1, "trust_score": 100, "anomaly_score": 0,
            "pattern_score": 0, "volatility": 0.0, "data_quality_score": 100, "consistency_score": 50.0}

def risky(uid):
    d = normal(uid); d.update({"amount": 12000.0, "currency": "GBP", "is_3d_secure": False, "tx_last_1m": 7,
                               "total_amount_5m": 20000.0, "is_proxy_or_vpn": True, "z_score": 4.2,
                               "trust_score": 20, "anomaly_score": 70, "pattern_score": 50})
    return d

def query(inp):
    t0 = time.perf_counter(); r = s.post(AUTH, json={"input": inp}, timeout=2); dt = (time.perf_counter() - t0) * 1000
    res = r.json().get("result", {}); return dt, bool(res.get("allow", False))

def stats(x):
    x = sorted(x); n = len(x); p = lambda q: x[min(n - 1, int(n * q))]
    return {"n": n, "mean": round(st.mean(x), 3), "sd": round(st.pstdev(x), 3), "p50": round(p(.5), 3),
            "p95": round(p(.95), 3), "p99": round(p(.99), 3), "max": round(x[-1], 3)}

out = {"n_per_test": N}
s.put(BLK, json={}, timeout=2)
for _ in range(50): query(normal("warm"))                       # ısınma
lat = [query(normal(f"u{i}"))[0] for i in range(N)]; out["normal_karar_ms"] = stats(lat)
res = [query(risky(f"r{i}")) for i in range(N)]; out["riskli_karar_ms"] = stats([r[0] for r in res]); out["riskli_allow_orani"] = sum(r[1] for r in res) / N
# engelli kullanıcı
s.put(f"{BLK}/bench_blocked", json={"reason": "bench", "blocked": True, "timestamp": time.time()}, timeout=2)
res = [query(normal("bench_blocked")) for _ in range(N)]; out["engelli_karar_ms"] = stats([r[0] for r in res]); out["engelli_allow_orani"] = sum(r[1] for r in res) / N
# güncelleme süresi
upd = []
for i in range(N):
    t0 = time.perf_counter(); r = s.put(f"{BLK}/bench_upd_{i}", json={"reason": "bench", "blocked": True, "timestamp": time.time()}, timeout=2)
    upd.append((time.perf_counter() - t0) * 1000); assert r.status_code == 204
out["guncelleme_ms"] = stats(upd)
# güncelleme -> etki
eff = []
for i in range(100):
    uid = f"bench_eff_{i}"; assert query(normal(uid))[1] is True
    t0 = time.perf_counter(); s.put(f"{BLK}/{uid}", json={"reason": "bench", "blocked": True, "timestamp": time.time()}, timeout=2)
    while True:
        dt, allow = query(normal(uid))
        if not allow: break
    eff.append((time.perf_counter() - t0) * 1000)
out["guncelleme_etki_ms"] = stats(eff)
s.put(BLK, json={}, timeout=2)                                  # temizlik: özgün durum (boş kara liste)
print(json.dumps(out, ensure_ascii=False, indent=1))
if OUT: json.dump(out, open(OUT, "w", encoding="utf8"), ensure_ascii=False, indent=1)
