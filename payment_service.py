import time
import json
from kafka import KafkaProducer
from prometheus_client import Counter, Histogram, Gauge, start_http_server, Info

# === PROMETHEUS METRİKLERİ ===

SERVICE_INFO = Info('payment_service', 'Payment Transaction Replay Service')
SERVICE_INFO.info({
    'version': '2.0',
    'mode': 'log-replay',
    'thesis': 'fintech-poc'
})

TRANSACTIONS_SENT = Counter(
    'payment_transactions_sent_total',
    'Total transactions sent to Kafka',
    ['currency', 'secure_status']
)

KAFKA_SEND_SUCCESS = Counter(
    'payment_kafka_send_success_total',
    'Successful Kafka message sends'
)

KAFKA_SEND_FAILURE = Counter(
    'payment_kafka_send_failure_total',
    'Failed Kafka message sends',
    ['error_type']
)

KAFKA_SEND_DURATION = Histogram(
    'payment_kafka_send_duration_seconds',
    'Time to send message to Kafka',
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0]
)

CURRENT_TPS = Gauge(
    'payment_current_throughput_tps',
    'Current transactions per second'
)

REPLAY_CYCLES = Counter(
    'payment_replay_cycles_total',
    'Number of times the transaction list was replayed'
)

# === KAFKA PRODUCER SETUP ===

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
    # Performans optimizasyonları
    batch_size=16384,
    linger_ms=10,
    acks='all',
    retries=3
)

TOPIC_NAME = 'payment-transactions'
DATA_FILE = 'real_transactions.json'

# === FONKSİYONLAR ===

def load_real_data():
    """JSON dosyasından gerçek transaction verilerini yükle"""
    with open(DATA_FILE, 'r') as f:
        return json.load(f)

def send_transaction(txn):
    """Transaction'ı Kafka'ya gönder ve metrik topla"""
    start_time = time.time()
    
    try:
        # Timestamp güncelle (canlı gibi görünsün)
        txn['timestamp'] = time.time()
        
        # Kafka'ya gönder
        future = producer.send(TOPIC_NAME, value=txn)
        record_metadata = future.get(timeout=10)
        
        # Metrikler
        duration = time.time() - start_time
        KAFKA_SEND_DURATION.observe(duration)
        KAFKA_SEND_SUCCESS.inc()
        
        # Etiketli sayaçlar
        secure_status = "3d_enabled" if txn.get('is_3d_secure') else "3d_disabled"
        TRANSACTIONS_SENT.labels(
            currency=txn.get('currency', 'UNKNOWN'),
            secure_status=secure_status
        ).inc()
        
        # Log
        status_icon = "🛡️ 3D" if txn['is_3d_secure'] else "⚠️ NO-3D"
        print(f"✉️  Sent: {txn['transaction_id']} | "
              f"{txn['amount']} {txn['currency']} | {status_icon} | "
              f"Kafka Latency: {duration*1000:.2f}ms")
        
        return True
        
    except Exception as e:
        KAFKA_SEND_FAILURE.labels(error_type=type(e).__name__).inc()
        print(f"❌ Kafka Error: {e}")
        return False

def calculate_tps(tx_count, elapsed_time):
    """TPS hesapla ve güncelle"""
    if elapsed_time > 0:
        tps = tx_count / elapsed_time
        CURRENT_TPS.set(tps)
        return tps
    return 0

# === ANA PROGRAM ===

if __name__ == "__main__":
    # Prometheus HTTP server başlat
    print("🚀 Payment Service (Log Replay Mode) Starting...")
    start_http_server(8002)
    print("📊 Metrics endpoint: http://localhost:8002/metrics")
    print(f"📂 Loading data from: {DATA_FILE}")
    print(f"📤 Publishing to Kafka topic: {TOPIC_NAME}\n")
    
    try:
        transactions = load_real_data()
        print(f"✅ Loaded {len(transactions)} transactions\n")
        
        cycle_count = 0
        
        # Sonsuz döngüde replay yap
        while True:
            cycle_count += 1
            cycle_start = time.time()
            
            print(f"\n{'='*60}")
            print(f"🔄 REPLAY CYCLE #{cycle_count}")
            print(f"{'='*60}\n")
            
            REPLAY_CYCLES.inc()
            sent_count = 0
            
            for txn in transactions:
                if send_transaction(txn):
                    sent_count += 1
                
                # Her işlem arası bekleme (configurable)
                time.sleep(3)  # 3 saniye delay = ~0.33 TPS
            
            cycle_duration = time.time() - cycle_start
            cycle_tps = calculate_tps(sent_count, cycle_duration)
            
            print(f"\n{'='*60}")
            print(f"✅ Cycle #{cycle_count} completed:")
            print(f"   - Transactions sent: {sent_count}")
            print(f"   - Duration: {cycle_duration:.2f}s")
            print(f"   - Average TPS: {cycle_tps:.2f}")
            print(f"{'='*60}\n")
            
            print("⏸️  Waiting 5 seconds before next cycle...\n")
            time.sleep(5)
    
    except KeyboardInterrupt:
        print("\n🛑 Service stopped by user")
        producer.close()
    except FileNotFoundError:
        print(f"\n❌ ERROR: '{DATA_FILE}' not found!")
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        producer.close()