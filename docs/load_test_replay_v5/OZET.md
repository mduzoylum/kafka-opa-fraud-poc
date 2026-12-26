# Yük testlerinin yeniden başlatmalı tekrarı (v5), 26 Aralık 2026

Kod: geliştirme deposunun 795ea4a sürümü (bu depoda bulunmaz; farklar için README, "Kod sürümü"). Her koşudan önce Fraud Service yeni süreç olarak başlatıldı.
Ortam: Apple M2, 8 çekirdek, 16 GB bellek, macOS 26.6.2, Docker Desktop 4.103.0 (8 CPU, 8,3 GB), Python 3.12.1, kafka-python 2.3.0, OPA 1.23.3, 3 bölüm. Ayrıntı: ortam.json.

## Okurken dikkat edilecekler

- **İlk koşu iki kez yapıldı.** constant_seed0'da servis logu 88 kimliği eksik, 2 kimliği çift gösterdi. Kafka konusunda 6.000 benzersiz kimlik vardı ve servis sayacı 6.000'di. Neden, Python 3.12.1'de çok iş parçacıklı tamponlu print çıktısının satır kaybetmesi; uygulamadan bağımsız bir deneyde de görüldü. Koşu aynı tohumla bir kez tekrarlandı (constant_seed0_tekrar). Tekrar ve sonraki tüm koşular PYTHONUNBUFFERED=1 ile yapıldı. Ortalamalara tekrar alındı, ilk koşu dahil edilmedi.
- **Saat etkisi:** Tüm koşular 00.57-01.15 arasında yapıldı. K6 ve anomali puanı işlem saatini kullandığı için ret payları gece koşullarına aittir.
- **Kural sayıları yalnızca reddedilen işlemlere aittir;** servis, izin verilen işlemlerin tetiklenen kurallarını loga yazmaz. Bir işlem birden çok kuralı tetikleyebilir.
- **`sayim/` altındaki ret gerekçesi toplamları** koşudaki ret sayısından biraz düşüktür; çok iş parçacıklı günlükte bazı gerekçe satırları birbirine karışmıştır. Kayıt düzeyindeki satırlar yayımlanmadan önce toplu sayılara indirgenmiştir.
- **Birikim saniyelik örneklemeden hesaplanır.** Gönderim sayacı her saniyelik paket bitince güncellendiği için değerler yaklaşıktır, küçük eksi değerler bundandır. 20., 40. ve 60. sn değerleri komşu örnekler arasında doğrusal aradeğerlemedir.
- **60. sn birikimi ve boşalma süresi,** "işlenen" sayacına dayanır; bu sayaç işlem kuyruktan alınıp işlenmeye başlarken artar.
- Güç durumu her koşunun öncesinde ve sonrasında kaydedildi; hepsinde adaptör bağlıydı.
- Yapılandırma dosyaları Docker'ın erişebildiği ev dizinindeki kopyadan bağlandı; container adlarına tezv5- öneki verildi; Kafdrop 9001 portuna alındı.

## Koşu bazında ölçümler

| Koşu | TPS | Yayın onayı ort. (ms) | Yayın onayı p95 (ms) | Yayın onayı p99 (ms) | OPA çağrısı ort. (ms) | OPA çağrısı p95 (ms) | Azami birikim | 20-40. sn verimi (işlem/sn) | 40. sn birikimi | 60. sn birikimi | Boşalma (sn) | Ret payı (%) | Pencere verimi (işlem/sn) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| constant_seed0 | 99,56 | 15,73 | 21,12 | 29,59 | 6,08 | 18,57 | 54,00 | 101,79 | 0,00 | 0,00 | 0,01 | 19,42 | 99,56 |
| constant_seed0_tekrar | 99,53 | 15,27 | 20,58 | 23,47 | 5,16 | 14,82 | 49,00 | 99,17 | 0,00 | 0,00 | 0,01 | 19,33 | 99,53 |
| constant_seed1 | 99,58 | 15,02 | 20,73 | 24,51 | 5,31 | 14,73 | 56,00 | 99,73 | 0,00 | 0,00 | 0,01 | 19,08 | 99,58 |
| constant_seed2 | 99,52 | 14,93 | 19,85 | 23,48 | 5,22 | 15,47 | 50,00 | 99,03 | 0,00 | 0,00 | 0,01 | 19,32 | 99,52 |
| constant_seed3 | 99,59 | 14,87 | 19,77 | 23,73 | 5,21 | 14,39 | 60,00 | 98,94 | 0,00 | 0,00 | 0,01 | 18,07 | 99,59 |
| constant_seed4 | 99,53 | 15,04 | 20,40 | 26,53 | 5,27 | 15,52 | 51,00 | 98,50 | 0,00 | 0,00 | 0,01 | 19,00 | 99,53 |
| campaign_seed0 | 232,32 | 17,92 | 23,47 | 26,40 | 4,05 | 9,00 | 419,00 | 493,72 | 124,55 | 0,00 | 0,01 | 23,15 | 232,32 |
| campaign_seed1 | 232,30 | 18,78 | 25,69 | 37,79 | 4,21 | 9,51 | 433,00 | 493,58 | 120,48 | 0,00 | 0,01 | 23,09 | 232,30 |
| campaign_seed2 | 232,20 | 18,07 | 23,61 | 26,04 | 4,09 | 9,25 | 390,00 | 492,88 | 109,74 | 0,00 | 0,01 | 22,80 | 232,20 |
| crisis_seed0 | 99,53 | 14,69 | 19,54 | 26,37 | 4,34 | 9,97 | 68,00 | 100,15 | 0,00 | 0,00 | 0,01 | 88,30 | 99,53 |
| crisis_seed1 | 99,54 | 14,77 | 19,61 | 23,90 | 4,38 | 11,66 | 71,00 | 100,49 | 0,00 | 0,00 | 0,01 | 88,17 | 99,54 |
| crisis_seed2 | 99,54 | 14,75 | 19,89 | 27,09 | 4,46 | 10,86 | 66,00 | 97,89 | 0,00 | -4,00 | 0,01 | 88,57 | 99,54 |

## Senaryo ortalamaları (ortalama ± örneklem standart sapması, n-1)

| Ölçü | Sabit yük (n=5) | Kampanya (n=3) | Buhran (n=3) |
|---|---|---|---|
| TPS | 99,55 ± 0,03 | 232,27 ± 0,06 | 99,54 ± 0,01 |
| Yayın onayı ort. (ms) | 15,03 ± 0,15 | 18,26 ± 0,46 | 14,74 ± 0,04 |
| Yayın onayı p95 (ms) | 20,27 ± 0,43 | 24,26 ± 1,24 | 19,68 ± 0,19 |
| Yayın onayı p99 (ms) | 24,34 ± 1,29 | 30,08 ± 6,68 | 25,79 ± 1,67 |
| OPA çağrısı ort. (ms) | 5,23 ± 0,06 | 4,12 ± 0,08 | 4,39 ± 0,06 |
| OPA çağrısı p95 (ms) | 14,99 ± 0,49 | 9,25 ± 0,26 | 10,83 ± 0,85 |
| Azami birikim | 53,20 ± 4,66 | 414,00 ± 21,93 | 68,33 ± 2,52 |
| 20-40. sn verimi (işlem/sn) | 99,08 ± 0,45 | 493,39 ± 0,45 | 99,51 ± 1,41 |
| 40. sn birikimi | 0,00 ± 0,00 | 118,25 ± 7,65 | 0,00 ± 0,00 |
| 60. sn birikimi | 0,00 ± 0,00 | 0,00 ± 0,00 | -1,33 ± 2,31 |
| Boşalma (sn) | 0,01 ± 0,00 | 0,01 ± 0,00 | 0,01 ± 0,00 |
| Ret payı (%) | 18,96 ± 0,52 | 23,01 ± 0,19 | 88,35 ± 0,20 |
| Pencere verimi (işlem/sn) | 99,55 ± 0,03 | 232,27 ± 0,06 | 99,54 ± 0,01 |

## Koşu öncesi/sonrası durum ve kimlik sayımı

| Koşu | Başlangıç | Güç ö/s | Önce: işlenen/birikim/engelli | Sonra: birikim | Gönderilen | Benzersiz işlenen | Yinelenen | Eksik | OPA HTTP | OPA bağlantı | OPA güncelleme | İşlem hatası |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| constant_seed0 | 00:57:48 | AC/AC | 0/0/0 | 0 | 6000 | 5912 | 2 | 88 | 0 | 0 | 0 | 0 |
| constant_seed0_tekrar | 01:00:47 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| constant_seed1 | 01:02:19 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| constant_seed2 | 01:03:33 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| constant_seed3 | 01:04:50 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| constant_seed4 | 01:06:06 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| campaign_seed0 | 01:07:23 | AC/AC | 0/0/0 | 0 | 14000 | 14000 | 0 | 0 | 0 | 0 | 0 | 0 |
| campaign_seed1 | 01:08:39 | AC/AC | 0/0/0 | 0 | 14000 | 14000 | 0 | 0 | 0 | 0 | 0 | 0 |
| campaign_seed2 | 01:09:56 | AC/AC | 0/0/0 | 0 | 14000 | 14000 | 0 | 0 | 0 | 0 | 0 | 0 |
| crisis_seed0 | 01:11:12 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| crisis_seed1 | 01:12:29 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |
| crisis_seed2 | 01:13:45 | AC/AC | 0/0/0 | 0 | 6000 | 6000 | 0 | 0 | 0 | 0 | 0 | 0 |

## Reddedilen işlemlerde kural tetiklenmeleri (servis logundaki XAI satırları)

| Koşu | K1 | K2 | K3 | K4 | K5 | K6 | K7 | K8 | K9 | K10 | K11 | K12 | K13 | K14 | K15 | K16 | K17 | K18 | K19 | K20 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| constant_seed0 | 460 | 328 | 4 | 95 | 0 | 683 | 175 | 0 | 0 | 0 | 0 | 452 | 0 | 0 | 0 | 628 | 195 | 0 | 116 | 45 |
| constant_seed0_tekrar | 468 | 331 | 6 | 96 | 0 | 693 | 181 | 0 | 0 | 0 | 0 | 464 | 0 | 0 | 0 | 628 | 197 | 0 | 121 | 44 |
| constant_seed1 | 461 | 341 | 4 | 106 | 0 | 682 | 188 | 0 | 0 | 0 | 0 | 454 | 0 | 0 | 0 | 626 | 213 | 0 | 111 | 40 |
| constant_seed2 | 448 | 337 | 4 | 103 | 0 | 677 | 195 | 0 | 0 | 0 | 0 | 445 | 0 | 0 | 0 | 615 | 184 | 0 | 112 | 46 |
| constant_seed3 | 447 | 310 | 7 | 87 | 1 | 661 | 176 | 0 | 0 | 0 | 0 | 439 | 0 | 0 | 0 | 602 | 200 | 0 | 108 | 35 |
| constant_seed4 | 463 | 315 | 5 | 103 | 0 | 701 | 194 | 0 | 0 | 0 | 0 | 459 | 0 | 0 | 0 | 621 | 203 | 0 | 102 | 40 |
| campaign_seed0 | 1035 | 753 | 15 | 231 | 2 | 1581 | 509 | 0 | 0 | 0 | 0 | 981 | 0 | 0 | 0 | 1575 | 453 | 0 | 250 | 522 |
| campaign_seed1 | 1032 | 758 | 12 | 227 | 1 | 1587 | 503 | 0 | 0 | 0 | 0 | 980 | 0 | 0 | 0 | 1580 | 454 | 0 | 257 | 476 |
| campaign_seed2 | 1069 | 752 | 13 | 224 | 2 | 1625 | 519 | 0 | 0 | 0 | 0 | 1005 | 0 | 0 | 0 | 1559 | 459 | 0 | 256 | 464 |
| crisis_seed0 | 3552 | 4569 | 339 | 1024 | 0 | 4106 | 1907 | 0 | 0 | 0 | 0 | 3504 | 0 | 0 | 0 | 2758 | 1318 | 0 | 716 | 38 |
| crisis_seed1 | 3532 | 4593 | 333 | 1035 | 1 | 4083 | 1936 | 0 | 0 | 0 | 0 | 3477 | 0 | 0 | 0 | 2791 | 1335 | 0 | 717 | 42 |
| crisis_seed2 | 3520 | 4655 | 350 | 1002 | 0 | 4113 | 1910 | 0 | 0 | 0 | 0 | 3487 | 0 | 0 | 0 | 2798 | 1302 | 0 | 700 | 28 |

## Tek kullanıcılı yoğun işlem testi

Gönderilen 30, ret almadan geçen 5, reddedilen 25. İlk ret 6. işlemde: K5 (+70) ve K16 (+30), risk 100. İşlem tutarları 500'den büyük tam sayılar olduğu için K16 da tetiklendi; K5 tek başına da ret eşiğine (70) ulaşır. Engelden sonraki 10 sorgunun 10'u kara liste gerekçesiyle reddedildi.
OPA sorgu süresi: engelden önce ort. 8,38 ms (5 sorgu), engelden sonra 10,42 ms (10 sorgu). Betiğin sonundaki "engellenen istekler 1 ms altında yanıtlanır" notu sabit metindir, bu ölçüm onu desteklemiyor.

## Model kontrolü

Ayrıntı: model_kontrol.json. Bankalı sonuçlar holdout_evaluation_results.json ile birebir aynı. Banka çıkarılınca test AUC: LR 0,620 → 0,620; karar ağacı 0,590 → 0,590; gradyan artırma 0,670 → 0,671.
