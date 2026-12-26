package fintech.authz

import rego.v1

# Varsayılan Karar Değerleri
default allow = false
default deny = false

# Input user_id yi string formatına çevir
user_id_str := sprintf("%v", [input.user_id])

# 1. MASAK Kara Liste Kontrolü
default is_blocked_user = false
is_blocked_user if {
    data.fintech.blocked_users[user_id_str]
}

# === 20 KURAL (eşik ve ağırlıklar yalnızca bu prototipe aittir) ===

# Kural 1: Sıradışı Yüksek Tutar (Can ve ark. 2020; Bolton ve Hand 2002)
triggered_rules contains {"id": 1, "name": "K1: Sıradışı Yüksek Tutar", "weight": 40} if input.amount > 5000

# Kural 2: 3D Secure Eksikliği ve Orta-Yüksek Tutar (EBA/ECB 2024; ECB 2023)
triggered_rules contains {"id": 2, "name": "K2: 3D Secure Eksikliği & Yüksek Tutar", "weight": 80} if {
    not input.is_3d_secure
    input.amount > 1000
}

# Kural 3: Yabancı Para Birimi ve Yüksek Tutar (MASAK 2024; EBA/ECB 2024)
triggered_rules contains {"id": 3, "name": "K3: Yabancı Para Birimi & Yüksek Tutar", "weight": 50} if {
    input.currency in ["USD", "GBP"]
    input.amount > 2000
}

# Kural 4: Ekstrem Limit İhlali (uygulayıcı tercihi, destekleyici kaynak yok)
triggered_rules contains {"id": 4, "name": "K4: Ekstrem Limit İhlali", "weight": 100} if input.amount > 25000

# Kural 5: Kart Deneme (Card Testing) Hız Kontrolü (Whitrow ve ark. 2009; Correa Bahnsen ve ark. 2016; Van Vlasselaer ve ark. 2015)
triggered_rules contains {"id": 5, "name": "K5: Kart Deneme Hız Anomalisi", "weight": 70} if input.tx_last_1m > 5

# Kural 6: Gece Yarısı Yüksek Tutar (Correa Bahnsen ve ark. 2016)
triggered_rules contains {"id": 6, "name": "K6: Gece Yarısı Yüksek Tutar", "weight": 60} if {
    input.hour >= 0
    input.hour < 5
    input.amount > 3000
}

# Kural 7: Toplam Limit Hızı (Whitrow ve ark. 2009; Correa Bahnsen ve ark. 2016; MASAK 2024)
triggered_rules contains {"id": 7, "name": "K7: Toplam Limit Hız Anomalisi", "weight": 80} if input.total_amount_5m > 15000

# Kural 8: Aynı Tutar Tekrarı (Whitrow ve ark. 2009; Van Vlasselaer ve ark. 2015; MASAK 2024)
triggered_rules contains {"id": 8, "name": "K8: Aynı Tutar Tekrarı", "weight": 50} if input.same_amount_repeat == true

# Kural 9: Hızlı Konum Değişimi - Impossible Travel (MASAK 2024)
triggered_rules contains {"id": 9, "name": "K9: Hızlı Konum Değişimi", "weight": 90} if input.impossible_travel == true

# Kural 10: Şüpheli Alt Ağ - Proxy/VPN (Jain ve ark. 2025)
triggered_rules contains {"id": 10, "name": "K10: Şüpheli Proxy/VPN IP Aralığı", "weight": 60} if input.is_proxy_or_vpn == true

# Kural 11: IP Ülke ve Kart Ülkesi Uyuşmazlığı (MASAK 2024; EBA/ECB 2024)
triggered_rules contains {"id": 11, "name": "K11: IP Ülke ve Kart Uyuşmazlığı", "weight": 50} if input.country_mismatch == true

# Kural 12: Yeni Kullanıcı Yüksek İlk İşlem (MASAK 2024)
triggered_rules contains {"id": 12, "name": "K12: Yeni Kullanıcı & Yüksek Tutar", "weight": 60} if {
    input.user_tx_count <= 2
    input.amount > 5000
}

# Kural 13: Geçmiş Başarısız İşlem Yoğunluğu (uygulayıcı tercihi, destekleyici kaynak yok)
triggered_rules contains {"id": 13, "name": "K13: Başarısız İşlem Yoğunluğu", "weight": 70} if input.failed_attempts_1h > 3

# Kural 14: Anlık Davranış Kayması - Z-Skor (Chandola ve ark. 2009; Bolton ve Hand 2002)
triggered_rules contains {"id": 14, "name": "K14: Davranışsal Z-Skor Anomalisi", "weight": 80} if input.z_score > 3.0

# Kural 15: Aşırı Sepet İçerik Adedi (uygulayıcı tercihi, destekleyici kaynak yok)
triggered_rules contains {"id": 15, "name": "K15: Aşırı Sepet İçeriği", "weight": 40} if {
    input.basket_item_count > 5
    input.amount > 2000
}

# Kural 16: Küsurat Davranışı Anomalisi (yuvarlak tutar sezgiseli; genel literatür Nigrini 2012, Durtschi ve ark. 2004)
triggered_rules contains {"id": 16, "name": "K16: Küsurat Anomalisi", "weight": 30} if input.fraction_anomaly == true

# Kural 17: Yüksek Riskli Banka Kodları (uygulayıcı tercihi, destekleyici kaynak yok; banka kodları kurgusaldır)
triggered_rules contains {"id": 17, "name": "K17: Yüksek Riskli Banka Kanalı", "weight": 50} if {
    input.bank in ["banka_a", "banka_b"]
    input.amount > 4000
}

# Kural 18: Aynı IP'den Farklı Kullanıcılar (MASAK 2024)
triggered_rules contains {"id": 18, "name": "K18: Ortak IP Çoklu Kullanıcı", "weight": 80} if input.users_on_ip_30m > 3

# Kural 19: 3D Secure Olmayan Yabancı Para Birimi (EBA/ECB 2024)
triggered_rules contains {"id": 19, "name": "K19: 3D Olmayan Yabancı Para Birimi", "weight": 90} if {
    not input.is_3d_secure
    input.currency != "TL"
}

# Kural 20: Hızlı Banka Değişimi (MASAK 2024)
triggered_rules contains {"id": 20, "name": "K20: Ardışık Çoklu Kart Denemesi", "weight": 85} if input.distinct_banks_count > 2

# === TOPLAM RİSK SKORU HESABI ===
weights := [r.weight | some r in triggered_rules]
total_risk_score := min([100, sum(weights)])

# Ekstrem limit kontrolü
has_extreme_limit if {
    some r in triggered_rules
    r.id == 4
}

# === REDDETME KOŞULLARI (DENY RULES) ===
deny if is_blocked_user
deny if input.trust_score < 40
deny if total_risk_score >= 70
deny if has_extreme_limit

# === GEREKÇE TANIMLARI (AÇIKLANABİLİRLİK) ===
reason_blacklist := "Kullanıcı OPA Kara Listesinde (MASAK Uyum Blokajı)" if is_blocked_user
reason_trust := "Güven Skoru Eşik Değeri Altında (Güven < 40 - Sıfır Güven Standartı)" if input.trust_score < 40
reason_extreme := "Ekstrem Limit İhlali (Tutar > 25000 TL)" if has_extreme_limit
reason_risk := sprintf("Risk Skoru Eşik Değeri Aşıldı (Risk: %v >= 70)", [total_risk_score]) if total_risk_score >= 70

decision_reason = reason_blacklist if { reason_blacklist }
else = reason_extreme if { reason_extreme }
else = reason_risk if { reason_risk }
else = reason_trust if { reason_trust }
else = "Politika kuralları başarıyla geçildi (İşlem Güvenli)"

# İzin Verme Kararı
allow if not deny
