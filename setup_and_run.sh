#!/bin/bash

echo "========================================"
echo "FinTech POC - Monitoring Setup Script"
echo "========================================"
echo ""

# 1. Dizin yapısı oluştur
echo "📁 Creating directory structure..."
mkdir -p monitoring/grafana/provisioning/{datasources,dashboards}

# 2. Mevcut containerları durdur
echo "🛑 Stopping existing containers..."
docker compose down

# 3. Volume'ları temizle (opsiyonel - sadece ilk kurulumda)
read -p "⚠️  Clean all volumes? This will delete all data (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]
then
    echo "🗑️  Removing volumes..."
    docker volume prune -f
fi

# 4. Docker Compose başlat
echo "🚀 Starting services..."
docker compose up -d

# 5. Servislerin ayağa kalkmasını bekle
echo "⏳ Waiting for services to be ready..."
sleep 15

# 6. Kafka topic oluştur (eğer yoksa)
echo "📋 Creating Kafka topic..."
docker exec kafka kafka-topics --create \
    --topic payment-transactions \
    --bootstrap-server localhost:29092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

# 7. Python dependencies yükle
echo "🐍 Installing Python dependencies..."
pip3 install -r requirements.txt

# 8. Servis durumlarını kontrol et
echo ""
echo "========================================"
echo "✅ Setup Complete! Service Status:"
echo "========================================"
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "========================================"
echo "📊 Access Points:"
echo "========================================"
echo "Grafana:           http://localhost:3000 (admin/admin123)"
echo "Prometheus:        http://localhost:9090"
echo "Kafdrop:           http://localhost:9000"
echo "OPA:               http://localhost:8181"
echo "cAdvisor:          http://localhost:8080"
echo "Node Exporter:     http://localhost:9100/metrics"
echo "Kafka Exporter:    http://localhost:9308/metrics"
echo ""
echo "========================================"
echo "🚀 Next Steps:"
echo "========================================"
echo "1. Terminal 1: python3 fraud_service.py"
echo "2. Terminal 2: python3 payment_service.py"
echo "3. Open Grafana"
echo "4. Watch metrics in real-time!"
echo ""