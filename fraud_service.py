"""
Fraud Detection Service v4 - Integrated XAI & 7-Metrics Engine
==============================================================
Bu versiyonda:
  - 20 adet statik kural tanımlanmıştır.
  - Akış halindeki işlemlerden kullanıcı profili oluşturularak dinamik metrikler hesaplanır.
  - 7 Akademik Metrik (Risk, Güven, Anomali, Örüntü, Kalite, Oynaklık, Tutarlılık) hesaplanır.
  - OPA (/v1/data/fintech/authz) karar servisi sorgulanır.
  - Prometheus üzerinden tüm 7 metrik ve OPA performans verileri dışa aktarılır.
  - Açıklanabilir Yapay Zeka (XAI) yerel ve genel açıklama modeli içerir.
"""

import json
import time
import datetime
import threading
import math
import requests
from kafka import KafkaConsumer
from concurrent.futures import ThreadPoolExecutor
from prometheus_client import Counter, Histogram, Gauge, start_http_server, Info

# === KONFİGÜRASYON ===
WORKER_THREADS  = 8     # Paralel işleme thread sayısı
MAX_POLL_RECORDS = 50   # Kafka'dan aynı anda çekilecek max mesaj
OPA_TIMEOUT     = 1.0   # OPA HTTP timeout (saniye)

# === PROMETHEUS METRİKLERİ ===
SERVICE_INFO = Info('fraud_service', 'Fraud Detection Service Information')
SERVICE_INFO.info({
    'version': '4.0',
    'model': 'integrated-xai-metrics',
    'thesis': 'fintech-poc'
})

TRANSACTIONS_PROCESSED = Counter('fraud_transactions_processed_total', 'Total processed')
FRAUD_DETECTED = Counter('fraud_transactions_detected_total', 'Number of fraud detected', ['reason'])
CLEAN_TRANSACTIONS = Counter('fraud_transactions_clean_total', 'Number of clean transactions')
PROCESSING_TIME = Histogram('fraud_processing_duration_seconds', 'Processing time per txn', buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5])

# 7 Akademik Metrik Gauges
RISK_SCORE_GAUGE = Gauge('fraud_risk_score', 'Current Risk Score (0-100)')
TRUST_SCORE_GAUGE = Gauge('fraud_trust_score', 'Current Trust Score (0-100)')
ANOMALY_SCORE_GAUGE = Gauge('fraud_anomaly_score', 'Current Anomaly Score (0-100)')
PATTERN_SCORE_GAUGE = Gauge('fraud_pattern_score', 'Current Pattern/Velocity Score (0-100)')
DATA_QUALITY_GAUGE = Gauge('fraud_data_quality_score', 'Current Data Quality Score (0-100)')
VOLATILITY_GAUGE = Gauge('fraud_volatility', 'Current Volatility Component')
CONSISTENCY_GAUGE = Gauge('fraud_consistency_score', 'Model Consistency Index (0-100)')

BLOCKED_USERS_GAUGE = Gauge('fraud_blocked_users_current', 'Current blocked users in OPA')
OPA_RESPONSE_TIME = Histogram('fraud_opa_response_duration_seconds', 'OPA API latency')
OPA_UPDATE_SUCCESS = Counter('fraud_opa_update_success_total', 'Successful OPA updates')
OPA_UPDATE_FAILURE = Counter('fraud_opa_update_failure_total', 'Failed OPA updates', ['error_type'])

# === KULLANICI PROFİLLERİ VE STATS (Dinamik Metrikler İçin) ===
# Thread-safe bellek yönetimi için lock'lar kullanılacaktır
profiles_lock = threading.Lock()
user_profiles = {}  # user_id -> profile dict
ip_profiles = {}    # ip -> list of user_ids in last 30 mins

# Tarihsel tutarlılık skoru için Confusion Matrix sayaçları
cm_lock = threading.Lock()
stats_cm = {"TP": 0, "TN": 0, "FP": 0, "FN": 0}

# === KAFKA VE OPA BAĞLANTILARI ===
consumer = KafkaConsumer(
    'payment-transactions',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='latest',
    enable_auto_commit=True,
    group_id='fraud-group-v4',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    max_poll_records=MAX_POLL_RECORDS,
)

OPA_AUTH_URL = "http://localhost:8181/v1/data/fintech/authz"
OPA_DATA_URL = "http://localhost:8181/v1/data/fintech/blocked_users"

_session_local = threading.local()

def get_session():
    if not hasattr(_session_local, 'session'):
        _session_local.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=8, max_retries=1)
        _session_local.session.mount('http://', adapter)
    return _session_local.session

# === DETAYLI DİNAMİK PROFİL YÖNETİMİ ===

def update_user_profile(user_id, txn):
    """Kullanıcının profil geçmişini günceller"""
    now = txn.get('timestamp', time.time())
    amount = txn.get('amount', 0.0)
    ip = txn.get('client_ip', '')
    bank = txn.get('bank', '')
    approved = txn.get('is_approved', True)
    err = txn.get('err_msg')

    with profiles_lock:
        if user_id not in user_profiles:
            user_profiles[user_id] = {
                "amounts": [],
                "timestamps": [],
                "ips": [],
                "banks": set(),
                "failed_attempts_1h": 0,
                "last_txn_time": now,
                "last_ip": ip,
                "total_tx_count": 0
            }
        
        prof = user_profiles[user_id]
        prof["total_tx_count"] += 1
        prof["amounts"].append(amount)
        if len(prof["amounts"]) > 10:
            prof["amounts"].pop(0)

        prof["timestamps"].append(now)
        # 1 saatten eski timestamp'leri temizle
        prof["timestamps"] = [t for t in prof["timestamps"] if now - t <= 3600]

        prof["ips"].append((ip, now))
        prof["ips"] = [(i, t) for (i, t) in prof["ips"] if now - t <= 3600]
        
        prof["banks"].add(bank)
        prof["last_txn_time"] = now
        prof["last_ip"] = ip

        if not approved or err:
            prof["failed_attempts_1h"] += 1
        
        # IP tabanlı profil güncelleme
        if ip:
            if ip not in ip_profiles:
                ip_profiles[ip] = []
            ip_profiles[ip].append((user_id, now))
            ip_profiles[ip] = [(u, t) for (u, t) in ip_profiles[ip] if now - t <= 1800]

def get_user_profile(user_id):
    with profiles_lock:
        if user_id in user_profiles:
            # Derin kopyasını al
            p = user_profiles[user_id]
            return {
                "amounts": list(p["amounts"]),
                "timestamps": list(p["timestamps"]),
                "ips": list(p["ips"]),
                "banks": set(p["banks"]),
                "failed_attempts_1h": p["failed_attempts_1h"],
                "last_txn_time": p["last_txn_time"],
                "last_ip": p["last_ip"],
                "total_tx_count": p["total_tx_count"]
            }
        return None

def get_users_on_ip_30m(ip):
    with profiles_lock:
        if ip in ip_profiles:
            return len(set(u for (u, t) in ip_profiles[ip]))
        return 0

# === 7 AKADEMİK METRİK MOTORU ===

def calculate_metrics_and_rules(txn):
    """
    7 Akademik Metrik ve OPA Bağlam Verileri Hazırlama Motoru.
    Her işlem için profil özelliklerini ve dinamik bağlamları hesaplar.
    """
    user_id = txn.get('user_id', 'UNKNOWN')
    amount = txn.get('amount', 0.0)
    currency = txn.get('currency', 'TL')
    is_3d = txn.get('is_3d_secure', False)
    ip = txn.get('client_ip', '')
    bank = txn.get('bank', '')
    basket_count = txn.get('basket_item_count', 0)
    now = txn.get('timestamp', time.time())

    # Profil bilgisi al
    prof = get_user_profile(user_id)
    if not prof:
        prof = {
            "amounts": [amount], "timestamps": [now], "ips": [(ip, now)], 
            "banks": {bank}, "failed_attempts_1h": 0, "last_txn_time": now, 
            "last_ip": ip, "total_tx_count": 1
        }

    # 1. VERİ KALİTESİ SKORU (S_dq)
    dq_score = 100
    dq_reasons = []
    if 'transaction_id' not in txn or not txn['transaction_id']:
        dq_score -= 30
        dq_reasons.append("Missing transaction_id (-30)")
    if 'user_id' not in txn or txn['user_id'] == 'UNKNOWN':
        dq_score -= 30
        dq_reasons.append("Missing user_id (-30)")
    if amount <= 0:
        dq_score -= 50
        dq_reasons.append("Invalid/Negative amount (-50)")
    if not ip or '.' not in ip:
        dq_score -= 20
        dq_reasons.append("Invalid IP format (-20)")
    if currency not in ['TL', 'USD', 'EUR', 'GBP']:
        dq_score -= 20
        dq_reasons.append("Unsupported currency (-20)")
    dq_score = max(0, dq_score)

    # 2. DİNAMİK PROFİL VE BAĞLAMSAL ÖZELLİKLER
    def diff_subnet(ip1, ip2):
        if not ip1 or not ip2: return False
        p1 = ip1.split('.')
        p2 = ip2.split('.')
        return len(p1) >= 2 and len(p2) >= 2 and (p1[0] != p2[0] or p1[1] != p2[1])

    tx_last_1m = sum(1 for t in prof["timestamps"] if now - t <= 60)
    
    try:
        txn_hour = datetime.datetime.fromtimestamp(now).hour
    except Exception:
        txn_hour = 0

    total_amount_5m = sum(amt for (amt, t) in zip(prof["amounts"], prof["timestamps"]) if now - t <= 300)
    
    recent_amounts = prof["amounts"][-3:]
    same_amount_repeat = len(recent_amounts) >= 3 and len(set(recent_amounts)) == 1

    impossible_travel = False
    if prof["last_ip"] and prof["last_ip"] != ip:
        time_diff = now - prof["last_txn_time"]
        if time_diff < 300 and diff_subnet(prof["last_ip"], ip):
            impossible_travel = True

    is_proxy_or_vpn = ip.startswith("185.") or ip.startswith("45.") or ip.startswith("104.")

    is_foreign_ip = ip.startswith("35.") or ip.startswith("137.") or ip.startswith("29.")
    # IP alanı veri setinden çıkarıldığı için (bkz. tez Bölüm 3.4.4, A1.1), ip='' olduğunda
    # bu kural sınanamaz; boş IP'yi "yerli IP" sayıp yalnızca para birimine göre tetiklenmesini
    # (K3/K19 ile yedekli ve yanıltıcı bir sonuç) önlemek için ip yoksa doğrudan False döndürülür.
    country_mismatch = bool(ip) and ((is_foreign_ip and currency == 'TL') or (not is_foreign_ip and currency in ['USD', 'GBP']))

    failed_attempts_1h = prof["failed_attempts_1h"]
    user_tx_count = prof["total_tx_count"]

    z_score = 0.0
    if len(prof["amounts"]) >= 3:
        mean = sum(prof["amounts"]) / len(prof["amounts"])
        variance = sum((x - mean) ** 2 for x in prof["amounts"]) / len(prof["amounts"])
        std_dev = math.sqrt(variance)
        if std_dev > 0:
            z_score = abs(amount - mean) / std_dev

    frac = amount - math.floor(amount)
    fraction_anomaly = amount > 500 and (frac > 0.98 or frac < 0.02)

    users_on_ip = get_users_on_ip_30m(ip)
    distinct_banks_count = len(prof["banks"])

    # 3. ANOMALİ SKORU (S_anomaly)
    anomaly_score = 0
    if z_score > 2.0:
        anomaly_score += 40
    if prof["last_ip"] and prof["last_ip"] != ip:
        anomaly_score += 30
    if txn_hour >= 0 and txn_hour < 5:
        anomaly_score += 30
    anomaly_score = min(100, anomaly_score)

    # 4. ÖRÜNTÜ SKORU (S_pattern)
    pattern_score = 0
    if tx_last_1m > 3:
        pattern_score += 50
    if users_on_ip > 2:
        pattern_score += 30
    if len(prof["amounts"]) >= 2 and prof["amounts"][-1] == prof["amounts"][-2]:
        pattern_score += 20
    pattern_score = min(100, pattern_score)

    # 5. OYNAKLIK BİLEŞENİ (V)
    volatility = 0.0
    if len(prof["amounts"]) >= 2:
        mean = sum(prof["amounts"]) / len(prof["amounts"])
        variance = sum((x - mean) ** 2 for x in prof["amounts"]) / len(prof["amounts"])
        volatility = math.sqrt(variance)

    # 6. MODEL TUTARLILIĞI SKORU (S_consistency)
    with cm_lock:
        total_eval = sum(stats_cm.values())
        if total_eval > 0:
            consistency_score = (stats_cm["TP"] + stats_cm["TN"]) / total_eval * 100
        else:
            consistency_score = 100.0

    # 7. GÜVEN SKORU (S_trust)
    max_anomaly_factor = max(anomaly_score, pattern_score)
    trust_score = dq_score * (1.0 - (max_anomaly_factor / 100.0))
    trust_score = max(0.0, trust_score)

    # OPA Input Payload'u
    opa_input = {
        "transaction_id": txn.get('transaction_id', 'UNKNOWN'),
        "user_id": str(user_id),
        "amount": amount,
        "currency": currency,
        "is_3d_secure": is_3d,
        "bank": bank,
        "tx_last_1m": tx_last_1m,
        "hour": txn_hour,
        "total_amount_5m": total_amount_5m,
        "same_amount_repeat": same_amount_repeat,
        "impossible_travel": impossible_travel,
        "is_proxy_or_vpn": is_proxy_or_vpn,
        "country_mismatch": country_mismatch,
        "user_tx_count": user_tx_count,
        "failed_attempts_1h": failed_attempts_1h,
        "z_score": round(z_score, 2),
        "basket_item_count": basket_count,
        "fraction_anomaly": fraction_anomaly,
        "users_on_ip_30m": users_on_ip,
        "distinct_banks_count": distinct_banks_count,
        "trust_score": round(trust_score, 2),
        "anomaly_score": anomaly_score,
        "pattern_score": pattern_score,
        "volatility": round(volatility, 2),
        "data_quality_score": dq_score,
        "consistency_score": round(consistency_score, 2)
    }

    return opa_input

# === OPA POLİTİKA MOTORU ENTEGRASYONU ===

def query_opa_decision(opa_input):
    """
    Tüm bağlamsal özellikleri OPA 20 Kural Motoruna gönderir ve OPA değerlendirmesini alır.
    """
    session = get_session()
    payload = {"input": opa_input}
    
    start_time = time.time()
    try:
        response = session.post(OPA_AUTH_URL, json=payload, timeout=OPA_TIMEOUT)
        duration = time.time() - start_time
        OPA_RESPONSE_TIME.observe(duration)
        
        if response.status_code == 200:
            res_json = response.json()
            result = res_json.get("result", {})
            allow = result.get("allow", False)
            reason = result.get("decision_reason", "Politika Kuralları Geçildi")
            risk_score = result.get("total_risk_score", 0)
            triggered_rules = result.get("triggered_rules", [])
            
            # XAI Açıklaması
            if triggered_rules:
                reasons_str = ", ".join(f"{r['name']} (+{r['weight']})" for r in triggered_rules)
                local_explanation = f"OPA 20 Kural Değerlendirmesi: {reasons_str}"
            else:
                local_explanation = "İşlem temizdir, OPA kurallarına tam uyumludur."
                
            return {
                "allow": allow,
                "decision_reason": reason,
                "risk_score": risk_score,
                "triggered_rules": triggered_rules,
                "local_explanation": local_explanation,
                "latency": duration
            }
        else:
            print(f"   ❌ OPA HTTP Hatası: {response.status_code}")
            return {
                "allow": True,
                "decision_reason": "OPA HTTP Hatası (Fallback)",
                "risk_score": 0,
                "triggered_rules": [],
                "local_explanation": "OPA bağlantısı kurulamadı.",
                "latency": 0
            }
    except Exception as e:
        print(f"   ❌ OPA Bağlantı Hatası: {e}")
        return {
            "allow": True,
            "decision_reason": f"OPA Bağlantı Hatası: {e} (Fallback)",
            "risk_score": 0,
            "triggered_rules": [],
            "local_explanation": "OPA bağlantısı kurulamadı.",
            "latency": 0
        }

def block_user_in_opa(user_id, reason):
    """OPA'da kullanıcıyı doğrudan engellenenler listesine ekler (DDoS/Hızlı engelleme)"""
    user_id_str = str(user_id)
    url = f"{OPA_DATA_URL}/{user_id_str}"
    payload = {"reason": reason, "blocked": True, "timestamp": time.time()}

    session = get_session()
    try:
        response = session.put(url, json=payload, timeout=OPA_TIMEOUT)
        if response.status_code == 204:
            OPA_UPDATE_SUCCESS.inc()
            BLOCKED_USERS_GAUGE.inc()
            print(f"   🚫 AKSIYON: User {user_id} OPA'da engellendi.")
            return True
    except Exception as e:
        OPA_UPDATE_FAILURE.labels(error_type='connection_error').inc()
        print(f"   ❌ OPA Güncelleme Hatası: {e}")
    return False

# === KULLANICI / REPLAY KONTROLÜ VE TUTARLILIK ===

def process_transaction(txn):
    start_time = time.time()
    
    try:
        TRANSACTIONS_PROCESSED.inc()
        
        user_id = txn.get('user_id', 'UNKNOWN')
        # Profili güncelle
        update_user_profile(user_id, txn)
        
        # Skorları ve OPA bağlamını hazırla
        opa_input = calculate_metrics_and_rules(txn)
        
        # OPA 20 Kural Motorunu sorgula
        opa_res = query_opa_decision(opa_input)
        allow = opa_res["allow"]
        decision_reason = opa_res["decision_reason"]
        risk_score = opa_res["risk_score"]
        triggered_rules = opa_res["triggered_rules"]
        local_explanation = opa_res["local_explanation"]
        opa_lat = opa_res["latency"]
        trust_score = opa_input["trust_score"]
        
        # Prometheus Gauges güncelle
        RISK_SCORE_GAUGE.set(risk_score)
        TRUST_SCORE_GAUGE.set(trust_score)
        ANOMALY_SCORE_GAUGE.set(opa_input["anomaly_score"])
        PATTERN_SCORE_GAUGE.set(opa_input["pattern_score"])
        DATA_QUALITY_GAUGE.set(opa_input["data_quality_score"])
        VOLATILITY_GAUGE.set(opa_input["volatility"])
        CONSISTENCY_GAUGE.set(opa_input["consistency_score"])

        # Karar karşılaştırma ve Confusion Matrix güncellemesi (Tarihsel etiket ile)
        is_fraud_label = txn.get('is_tc40_cb', False)
        system_predicted_fraud = not allow
        
        with cm_lock:
            if system_predicted_fraud and is_fraud_label:
                stats_cm["TP"] += 1
            elif not system_predicted_fraud and not is_fraud_label:
                stats_cm["TN"] += 1
            elif system_predicted_fraud and not is_fraud_label:
                stats_cm["FP"] += 1
            elif not system_predicted_fraud and is_fraud_label:
                stats_cm["FN"] += 1

        # Raporlama
        txn_id = txn.get('transaction_id', 'UNKNOWN')
        if not allow:
            reason_labels = ", ".join(r["name"] for r in triggered_rules)
            FRAUD_DETECTED.labels(reason=reason_labels if reason_labels else decision_reason).inc()
            
            print(f"\n⚠️  FRAUD ALARM! (OPA Reddi)")
            print(f"   Txn ID  : {txn_id}")
            print(f"   User    : {user_id}")
            print(f"   Risk Sk : {risk_score} | Güven Sk: {trust_score}")
            print(f"   Gerekçe : {decision_reason}")
            print(f"   XAI     : {local_explanation}")
            print(f"   OPA Süre: {opa_lat*1000:.2f}ms")
            
            # Eğer risk skoru aşırı yüksekse (>=70), OPA kara listesine ekle
            if risk_score >= 70:
                block_user_in_opa(user_id, decision_reason)
        else:
            CLEAN_TRANSACTIONS.inc()
            print(f"✅ Temiz: {txn_id} | User: {user_id} | Risk: {risk_score} | Güven: {trust_score}")

    except Exception as e:
        print(f"❌ İşlem hatası: {e}")
    finally:
        PROCESSING_TIME.observe(time.time() - start_time)

# === ANA PROGRAM ===

if __name__ == "__main__":
    print("🚀 Fraud Detection Service v4 (Integrated XAI & Metrics) Starting...")
    print(f"   Worker threads : {WORKER_THREADS}")
    print(f"   Max poll records: {MAX_POLL_RECORDS}")
    
    # Prometheus sunucusunu başlat
    start_http_server(8003)
    print("📊 Prometheus Metrics: http://localhost:8003/metrics")
    print("🕵️  Listening to Kafka topic: payment-transactions\n")
    
    with ThreadPoolExecutor(max_workers=WORKER_THREADS) as executor:
        try:
            for message in consumer:
                executor.submit(process_transaction, message.value)
        except KeyboardInterrupt:
            print("\n🛑 Servis durduruldu.")
        finally:
            consumer.close()
            print("✅ Kafka kapatıldı.")