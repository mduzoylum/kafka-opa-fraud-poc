# Fraud kuralları: kaynak doğrulama kaydı

Tarih: 21 Eylül 2026. Amaç: Çizelge 3.5'teki 20 kuralın her kaynağının **var olduğunu** ve **kuralın davranışını gerçekten desteklediğini** birincil metinden ya da yayın özetinden sınamak. Tezdeki karşılığı: Çizelge 3.5 (kanıt düzeyi) ve Ek-1.

Yöntem notu: her atıf aşağıdaki gibi ayrıca sınandı; doğrulanamayan atıflar tezden çıkarıldı.

## Kanıt düzeyleri
- **A** (7 kural): hakemli akademik kaynak özellik ailesini destekler: K1, K5, K6, K7, K8, K10, K14
- **B** (8 kural): yalnızca resmî düzenleyici/kurumsal kaynak: K2, K3, K9, K11, K12, K18, K19, K20
- **C** (5 kural): destekleyici kaynak yok ya da kuralla doğrudan örtüşmüyor: K4, K13, K15, K16, K17

## Birincil kaynaklarda doğrulananlar
| Kaynak | Doğrulama yöntemi | Bulgu |
|---|---|---|
| MASAK Şüpheli İşlem Bildirim Rehberi (Ödeme/E-Para, sürüm 2.0) | PDF metni; T-006-2.x kodları tek tek okundu | 2.2, 2.75 (nadir/farklı para birimi); 2.65 (aynı gün uzak lokasyonlar); 2.42, 2.62 (aynı IP, çok hesap); 2.13 (yeni hesapta yüksek hareket); 2.63 (riskli ülke kartı); 2.59 (çok sayıda farklı kart); 2.6, 2.11 (tekrarlı/yakın tutar); 2.26, 2.66 (ani tutar/bakiye değişimi). Hepsi **mevcut**; K7, K8, K11, K12, K20 için eşleşme **kısmi** |
| EBA/ECB 2024 Report on Payment Fraud | PDF metni (35 sayfa) | SCA'lı işlemlerde fraud oranı SCA'sızlardan düşük; AEA dışı karşı tarafta kart fraud oranı ≈ 10× yüksek; kart fraud'unun %28'i AEA dışı sınır ötesi (2023 H1) |
| ECB 2023 Report on Card Fraud 2020–2021 | PDF metni | 3D Secure yaygınlaşması nedeniyle CNP fraud'unda keskin düşüş. Rapor işlem bazında "SCA'sızda daha yüksek oran" **demiyor** (bu ifade EBA/ECB 2024'e taşındı) |
| Correa Bahnsen ve ark. 2016 | Özet (Semantic Scholar) | İşlem toplulaştırma stratejisi + von Mises ile periyodik zaman özellikleri |
| Van Vlasselaer ve ark. 2015 (APATE) | Özet | Güncellik–sıklık–parasal değer (RFM) özellikleri + ağ tabanlı özellikler |
| Can ve ark. 2020 (IEEE Access 8) | Özet + Crossref | Türkiye'de 35 bankanın 4 milyar işlemi; kart tipi, işlem özellikleri ve tutar tabanlı profil modelleri; kural tabanlı sistemlerin statik yapısının aşıldığı |
| Dal Pozzolo ve ark. 2018 | Özet | Doğrulama gecikmesi (verification latency), sınıf dengesizliği, kavram kayması |
| Jain ve ark. 2025 | Özet | VPN/proxy/Tor'un siber suçlularca kimlik gizlemek için kullanımı (ödeme fraud'uyla ilişkisi dolaylı) |

## Doğrulanamayan ya da desteklemeyen, tezden çıkarılan atıflar
| Atıf | Kural | Neden |
|---|---|---|
| FED 2023 (Payments Study) | K1 | Tutar–risk ilişkisi için doğrulanabilir ifade bulunamadı |
| BCBS (t.y.), FATF 2023 | K4 | 25.000 TL tekil limit için dayanak yok |
| PCI DSS 4.0 (Req. 8.3.4) | K5 | Kullanıcı kimlik doğrulama kilitlemesiyle ilgili; kart deneme (card testing) davranışını tanımlamıyor |
| SWIFT CSCF 2023 | K13 | Başarısız ödeme yoğunluğunu tanımlamıyor |
| FATF 2020 (Dijital Kimlik) | K10 | VPN/proxy ile bağı doğrulanamadı |
| ECB 2023 | K17 | Veriden türeyen kuralı desteklemiyor |
| Visa 2023 | K19 | K19'un davranışını doğrulayan ifade bulunamadı |
| Nigrini 2012 | K14 | Benford yöntemi; Z-skoru sapmasıyla ilgisi yok (K16 ve S_anomaly metninde kalıyor) |

## Notlar
1. **K16:** Benford (ilk rakam) çalışmaları muhasebe verisine ilişkindir; küsurat uyarlaması tezindir, bu yüzden destek "Kısmi" olarak işaretlenmiştir.
2. **Whitrow ve ark. (2009), Bolton ve Hand (2002):** künyeleri Crossref kaydıyla doğrulanmıştır.
