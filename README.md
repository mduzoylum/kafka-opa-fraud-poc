# Kafka ve OPA tabanlı asenkron dolandırıcılık analizi: kavram kanıtı

Bu depo, Selçuk Üniversitesi Fen Bilimleri Enstitüsü'nde hazırlanan yüksek lisans tezindeki prototipin kodunu, yapılandırmasını ve ölçüm çıktılarını içerir. Prototip yalnızca asenkron analiz hattını (Kafka, Fraud Service, OPA) kapsar; bir ödeme kuruluşunun canlı sistemini, kurallarını veya eşiklerini göstermez.

**Veri:** Depoda gerçek işlem kaydı yoktur. Tezde kullanılan 10.822 kayıt, kaynak kurumun izni kapsamında paylaşılamaz. `data/ornek_sentetik_islemler.json` içindeki 9 kayıt tamamen kurgusaldır.

## Çalıştırma

Gereksinim: Docker, Python 3.12.

```bash
docker compose up -d
docker exec kafka kafka-topics --create --topic payment-transactions \
    --bootstrap-server localhost:29092 --partitions 3 --replication-factor 1 --if-not-exists
pip install -r requirements.txt

cp data/ornek_sentetik_islemler.json real_transactions.json   # kurgusal veriyle deneme
python fraud_service.py        # 1. terminal, metrikler: localhost:8003/metrics
python payment_service.py      # 2. terminal, 3 saniyede bir işlem gönderir
```

`txn_synthetic_009` kaydı K2, K3 ve K19 kurallarını tetikler; kullanıcı 9007 kara listeye alınır:

```bash
curl -X POST localhost:8181/v1/data/fintech/authz/allow \
  -H "Content-Type: application/json" -d '{"input": {"user_id": 9007}}'
# {"result": false}
```

Arayüzler: Kafdrop `localhost:9000`, Prometheus `localhost:9090`, Grafana `localhost:3000`. Grafana parolası yalnızca yerel deneme içindir.

Yük testi (`real_transactions.json` gerekir): `python scripts/load_test_replay.py --mode constant --duration 60 --seed 0 --out sonuc.json`

## Dosyalar

| Yol | İçerik |
|---|---|
| `fraud_service.py`, `payment_service.py`, `policy.rego` | Analiz servisi, işlem gönderici ve 20 kurallı OPA politikası |
| `scripts/load_test_replay.py`, `scripts/simulate_ddos.py` | Yük testi ve yoğun işlem testi |
| `scripts/opa_microbench.py`, `scripts/block_latency.py` | Yüksüz OPA ölçümü ve kara listeye alma süresi |
| `scripts/evaluate_institution_data.py` | Kurum verisindeki yedi alanla yapılan çevrimdışı değerlendirme |
| `docs/load_test_replay_v5/` | Tezdeki yük testleri: özet `OZET.md`, ortam `ortam.json` |
| `docs/olcumler/` | OPA mikro ölçümü ve kara listeye alma süresi çıktıları |
| `docs/onceki_olcumler/load_test_replay_v4/` | Servis yeniden başlatılmadan yapılan önceki koşular; güncel sonuç değildir |
| `docs/institution_data_results.json` | Çevrimdışı değerlendirmenin toplu sonuçları |
| `docs/veri_semasi_ve_ornek.md`, `docs/kural_kaynak_dogrulama.md` | Veri şeması ve kuralların kaynak kaydı |

## Tezdeki yük testi sonuçları

Ortalama ± örneklem standart sapması. Her koşudan önce Fraud Service yeniden başlatılmış, kara liste sıfırlanmıştır.

| Ölçü | Sabit yük, 100 TPS (5 koşu) | Kampanya, 20 sn 500 TPS (3 koşu) | Yüksek tutar (3 koşu) |
|---|---|---|---|
| Verim (TPS) | 99,55 ± 0,03 | 232,27 ± 0,06 (sıçramada 493,39 ± 0,45) | 99,54 ± 0,01 |
| Kafka yayın onayı, p99 (ms) | 24,34 ± 1,29 | 30,08 ± 6,68 | 25,79 ± 1,67 |
| OPA çağrısı, p95 (ms), hedef < 10 | 14,99 ± 0,49 | 9,25 ± 0,26 | 10,83 ± 0,85 |
| Azami işlenmemiş mesaj | 53 ± 5 | 414 ± 22 | 68 ± 3 |

Ölçümler tek makinede ve yalnızca asenkron hatta yapılmıştır.

## Kod sürümü

Ölçümler, geliştirme deposunun `795ea4a` sürümüyle yapıldı. Bu depo o sürümden yayım için hazırlandı. Uygulama servislerinin (`fraud_service.py`, `payment_service.py`) kodu aynıdır. Farklar:

- `policy.rego`: K17'deki banka kodları kurgusal `banka_a` ve `banka_b` ile değiştirildi, kaynak açıklamaları tezdeki doğrulanmış kaynaklara göre yazıldı, K4 gerekçe metni kısaltıldı. Eşikler, ağırlıklar ve karar mantığı değişmedi. Banka kodları aynı biçimde eşlendiğinde iki politika 5.000 rastgele girdide aynı kararı, puanı ve kural kümesini verdi (OPA 1.23.3).
- Ölçüm betiklerindeki banka kodları da aynı biçimde değiştirildi. Kendi verinizde `bank` alanını bu kodlara eşlemezseniz K17 tetiklenmez.
- Tezde kullanılmayan eski betikler ve çıktılar alınmadı.

Bilinen uygulama hataları (K9 ve K14'ün tetiklenememesi gibi) tezde açıklanmıştır ve burada düzeltilmemiştir.
