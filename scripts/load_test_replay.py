#!/usr/bin/env python3
"""
load_test_replay.py
===================
Gerçek işlem kayıtlarını (real_transactions.json) Kafka'ya "Log Replay" yöntemiyle
yükleyen ve Fraud Service'in davranışını eş zamanlı olarak ölçen yük testi.

Rastgele üretilmiş işlem gönderen önceki sürümden farklı olarak bu betik
kaynak kurumdan alınan 10.822 kayıttan örnekleme yaparak gerçek kayıtları gönderir.

Ölçülenler (her koşu için JSON çıktısı):
  * Yük üretici tarafı : gönderilen/başarılı/başarısız işlem, gerçekleşen TPS,
                          Kafka yayın onayı (ack) gecikmesi (ort., p50, p95, p99)
  * Fraud Service      : işlenen işlem sayısı, saniyelik verim, OPA çağrı süresi
                          (histogramdan ortalama ve p95), tespit edilen fraud oranı
  * Kafka birikimi     : (i) tüketici grubunun commit'lenmiş offset'ine göre lag,
                          (ii) gönderilen - işlenen (gerçek birikim) ve boşalma süresi

Ön koşul: docker-compose altyapısı (Kafka, OPA) ve fraud_service.py çalışıyor olmalı.
Kullanım: python scripts/load_test_replay.py --mode constant --duration 60 --seed 0 --out sonuc.json
"""
import argparse, json, math, random, re, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
import requests
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

TOPIC = "payment-transactions"
GROUP = "fraud-group-v4"
METRICS_URL = "http://localhost:8003/metrics"
OPA_BLOCKED = "http://localhost:8181/v1/data/fintech/blocked_users"

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["constant", "campaign", "crisis"], default="constant")
ap.add_argument("--duration", type=int, default=60)
ap.add_argument("--tps", type=int, default=100)
ap.add_argument("--threads", type=int, default=20)
ap.add_argument("--seed", type=int, default=0)
ap.add_argument("--data", default="real_transactions.json")
ap.add_argument("--out", default=None)
ap.add_argument("--drain-timeout", type=int, default=60)
ap.add_argument("--user-pool", type=int, default=0,
                 help="0: veri setindeki gerçek user_id (500) kullanılır. >0: her replay edilen kayda bu "
                      "aralıkta (1..N) sentetik bir user_id atanır; işlem İÇERİĞİ (tutar, para birimi, "
                      "3D Secure, banka vb.) gerçek kayıttan gelir, yalnızca kullanıcı kimliği genişletilir. "
                      "Amaç: küçük (500) kullanıcı havuzunun OPA kara listesini hızla doygunluğa "
                      "ulaştırıp yük senaryosunu bilgilendirici olmaktan çıkarmasını önlemek (bkz. A5.3).")
args = ap.parse_args()

# ---------------------------------------------------------------- yardımcılar
def target_tps(elapsed):
    if args.mode == "campaign" and 20 <= elapsed < 40:
        return args.tps * 5
    return args.tps

def parse_metrics(text):
    m = {"processed": 0.0, "detected": 0.0, "clean": 0.0, "opa_sum": 0.0, "opa_count": 0.0, "opa_buckets": {}}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        if line.startswith("fraud_transactions_processed_total "):
            m["processed"] = float(line.split()[-1])
        elif line.startswith("fraud_transactions_detected_total"):
            m["detected"] += float(line.split()[-1])
        elif line.startswith("fraud_transactions_clean_total "):
            m["clean"] = float(line.split()[-1])
        elif line.startswith("fraud_opa_response_duration_seconds_sum"):
            m["opa_sum"] = float(line.split()[-1])
        elif line.startswith("fraud_opa_response_duration_seconds_count"):
            m["opa_count"] = float(line.split()[-1])
        elif line.startswith("fraud_opa_response_duration_seconds_bucket"):
            le = re.search(r'le="([^"]+)"', line).group(1)
            m["opa_buckets"][float("inf") if le == "+Inf" else float(le)] = float(line.split()[-1])
    return m

def hist_quantile(q, b0, b1):
    """Prometheus histogram_quantile: iki anlık görüntü arasındaki artıştan (doğrusal aradeğerleme)."""
    les = sorted(b1)
    inc = [(le, b1[le] - b0.get(le, 0.0)) for le in les]
    total = inc[-1][1]
    if total <= 0:
        return None
    rank, prev_le, prev_c = q * total, 0.0, 0.0
    for le, c in inc:
        if c >= rank:
            if math.isinf(le):
                return prev_le
            return prev_le + (le - prev_le) * ((rank - prev_c) / (c - prev_c)) if c > prev_c else le
        prev_le, prev_c = le, c
    return None

def pct(sorted_list, p):
    return sorted_list[min(len(sorted_list) - 1, int(len(sorted_list) * p))] if sorted_list else 0.0

# ---------------------------------------------------------------- veri
data = json.load(open(args.data, encoding="utf8"))
rng = random.Random(args.seed)
pool = []
def next_record():
    global pool
    if not pool:
        pool = data[:]
        rng.shuffle(pool)
    return pool.pop()

def make_txn(i):
    t = dict(next_record())
    t["transaction_id"] = f"replay_{args.mode}_{args.seed}_{i}_{t['transaction_id']}"
    t["timestamp"] = time.time()
    if args.user_pool > 0:
        t["user_id"] = rng.randint(1, args.user_pool)
    if args.mode == "crisis":                       # Ekonomik buhran: tutar x10, %90 3D Secure'suz
        t["amount"] = round(float(t["amount"]) * 10, 2)
        if rng.random() < 0.90:
            t["is_3d_secure"] = False
    return t

producer = KafkaProducer(bootstrap_servers=["localhost:9092"],
                         value_serializer=lambda x: json.dumps(x).encode("utf-8"),
                         batch_size=65536, linger_ms=10, acks=1, retries=2)
lag_consumer = KafkaConsumer(bootstrap_servers=["localhost:9092"], group_id=GROUP, enable_auto_commit=False)
parts = [TopicPartition(TOPIC, p) for p in sorted(lag_consumer.partitions_for_topic(TOPIC))]

def committed_lag():
    ends = lag_consumer.end_offsets(parts)
    return sum(ends[p] - (lag_consumer.committed(p) or 0) for p in parts)

def send(i):
    txn = make_txn(i)
    t0 = time.time()
    try:
        producer.send(TOPIC, value=txn).get(timeout=5)
        return True, time.time() - t0
    except Exception:
        return False, time.time() - t0

# ---------------------------------------------------------------- koşu
def scrape():
    return parse_metrics(requests.get(METRICS_URL, timeout=2).text)

requests.put(OPA_BLOCKED, json={}, timeout=2)         # her koşuda OPA engel listesini sıfırla
time.sleep(1.0)
base = scrape(); base_lag = committed_lag()
series, stop = [], threading.Event()
sent_counter = {"n": 0}

def monitor():
    while not stop.is_set():
        try:
            s = scrape(); series.append({"t": time.time(), "processed": s["processed"] - base["processed"],
                                         "sent": sent_counter["n"], "committed_lag": committed_lag() - base_lag})
        except Exception:
            pass
        stop.wait(1.0)

mon = threading.Thread(target=monitor, daemon=True); mon.start()
lat, ok, fail, i_txn = [], 0, 0, 0
start = time.time()
with ThreadPoolExecutor(max_workers=100 if args.mode == "campaign" else args.threads) as ex:
    while True:
        el = time.time() - start
        if el >= args.duration:
            break
        b0 = time.time(); n = target_tps(el)
        futs = [ex.submit(send, i_txn + k) for k in range(n)]
        i_txn += n
        for f in futs:
            s_ok, l = f.result()
            if s_ok: ok += 1; lat.append(l)
            else: fail += 1
        sent_counter["n"] = ok + fail
        d = time.time() - b0
        if d < 1.0:
            time.sleep(1.0 - d)
send_end = time.time(); wall = send_end - start
sent = ok + fail

# boşalma: Fraud Service gönderilen tüm işlemleri işleyene kadar bekle
mid = scrape(); t_drain0 = time.time(); drained = None
while time.time() - t_drain0 < args.drain_timeout:
    cur = scrape()
    if cur["processed"] - base["processed"] >= sent:
        drained = time.time() - t_drain0; break
    time.sleep(0.5)
end = scrape(); stop.set(); mon.join(timeout=3)
requests.put(OPA_BLOCKED, json={}, timeout=2)         # koşu sonrası temizlik

lat.sort()
proc_in_window = mid["processed"] - base["processed"]
deltas = [b["processed"] - a["processed"] for a, b in zip(series, series[1:])]
backlog = [s["sent"] - s["processed"] for s in series]
res = {
    "config": {"mode": args.mode, "duration_s": args.duration, "target_tps": args.tps, "threads": args.threads,
               "seed": args.seed, "source": "real_transactions.json (Log Replay, örnekleme)",
               "user_pool": args.user_pool if args.user_pool > 0 else 500},
    "load_generator": {"sent": sent, "success": ok, "failed": fail, "wall_s": round(wall, 3),
                       "actual_tps": round(sent / wall, 2), "success_rate_percent": round(ok / sent * 100, 2),
                       "ack_latency_ms": {"average": round(sum(lat) / len(lat) * 1000, 2), "p50": round(pct(lat, .50) * 1000, 2),
                                          "p95": round(pct(lat, .95) * 1000, 2), "p99": round(pct(lat, .99) * 1000, 2),
                                          "max": round(lat[-1] * 1000, 2)}},
    "fraud_service": {"processed_total": end["processed"] - base["processed"],
                      "processed_within_send_window": proc_in_window,
                      "throughput_tps_window": round(proc_in_window / wall, 2),
                      "steady_throughput_tps_median": sorted(deltas)[len(deltas) // 2] if deltas else None,
                      "drain_seconds_after_send": None if drained is None else round(drained, 2),
                      "opa_call_ms_mean": round((end["opa_sum"] - base["opa_sum"]) / max(1, end["opa_count"] - base["opa_count"]) * 1000, 2),
                      "opa_call_ms_p95_est": None if hist_quantile(.95, base["opa_buckets"], end["opa_buckets"]) is None else round(hist_quantile(.95, base["opa_buckets"], end["opa_buckets"]) * 1000, 2),
                      "opa_call_count": end["opa_count"] - base["opa_count"],
                      "denied_share_percent": round((end["detected"] - base["detected"]) / max(1, end["processed"] - base["processed"]) * 100, 2)},
    "kafka_backlog": {"max_unprocessed": max(backlog) if backlog else None,
                      "max_committed_lag": max((s["committed_lag"] for s in series), default=None),
                      "final_committed_lag": series[-1]["committed_lag"] if series else None},
    "series": [{"t": round(s["t"] - start, 2), "processed": s["processed"], "sent": s["sent"], "committed_lag": s["committed_lag"]} for s in series],
}
if args.out:
    json.dump(res, open(args.out, "w", encoding="utf8"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in res.items() if k != "series"}, ensure_ascii=False, indent=1))
