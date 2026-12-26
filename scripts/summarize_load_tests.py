#!/usr/bin/env python3
"""docs/load_test_replay/*.json çıktılarından ortalama ± standart sapma özeti (SUMMARY.md) üretir."""
import glob, json, os, statistics as st
DIR = "docs/load_test_replay"
def load(mode): return [json.load(open(f, encoding="utf8")) for f in sorted(glob.glob(f"{DIR}/{mode}_*.json"))]
M = [("Gönderilen işlem", lambda r: r["load_generator"]["sent"]), ("Gerçekleşen TPS", lambda r: r["load_generator"]["actual_tps"]),
     ("Başarı oranı (%)", lambda r: r["load_generator"]["success_rate_percent"]),
     ("Kafka yayın onay gecikmesi ort. (ms)", lambda r: r["load_generator"]["ack_latency_ms"]["average"]),
     ("  p50 (ms)", lambda r: r["load_generator"]["ack_latency_ms"]["p50"]), ("  p95 (ms)", lambda r: r["load_generator"]["ack_latency_ms"]["p95"]),
     ("  p99 (ms)", lambda r: r["load_generator"]["ack_latency_ms"]["p99"]), ("  maks. (ms)", lambda r: r["load_generator"]["ack_latency_ms"]["max"]),
     ("Fraud Service işlenen işlem", lambda r: r["fraud_service"]["processed_total"]),
     ("Fraud Service verimi, gönderim penceresi (TPS)", lambda r: r["fraud_service"]["throughput_tps_window"]),
     ("Gönderim sonrası boşalma süresi (s)", lambda r: r["fraud_service"]["drain_seconds_after_send"]),
     ("OPA çağrı süresi, Fraud Service içi, ort. (ms)", lambda r: r["fraud_service"]["opa_call_ms_mean"]),
     ("OPA çağrı süresi, histogramdan p95 tahmini (ms)", lambda r: r["fraud_service"]["opa_call_ms_p95_est"]),
     ("OPA'nın reddettiği işlem payı (%)", lambda r: r["fraud_service"]["denied_share_percent"]),
     ("Azami işlenmemiş mesaj birikimi", lambda r: r["kafka_backlog"]["max_unprocessed"]),
     ("Azami commit'lenmiş offset lag'i", lambda r: r["kafka_backlog"]["max_committed_lag"])]
L = ["# Gerçek Kayıtlarla Log Replay Yük Testi — Özet\n", "Ortalama ± standart sapma (koşular arası). Kaynak: `scripts/load_test_replay.py`.\n"]
for mode, title in (("constant", "Sabit yük (100 TPS, 60 s)"), ("campaign", "Kampanya (20–40. s: 500 TPS)"), ("crisis", "Ekonomik buhran (tutar ×10, %90 3D Secure'suz)")):
    R = load(mode)
    if not R: continue
    L.append(f"\n## {title} — {len(R)} bağımsız koşu\n"); L.append("| Metrik | Ort. ± sd | Min | Maks |"); L.append("|---|---|---|---|")
    for n, f in M:
        v = [f(r) for r in R if f(r) is not None]
        L.append(f"| {n} | {st.mean(v):.2f} ± {(st.stdev(v) if len(v) > 1 else 0):.2f} | {min(v):.2f} | {max(v):.2f} |")
if os.path.exists(f"{DIR}/opa_micro.json"):
    o = json.load(open(f"{DIR}/opa_micro.json", encoding="utf8"))
    L.append("\n## OPA mikro ölçümü (yüksüz, n=%d, tek iş parçacığı)\n" % o["n_per_test"]); L.append("| Ölçüm | Ort. | Std | p50 | p95 | p99 | Maks |"); L.append("|---|---|---|---|---|---|---|")
    for k, n in (("normal_karar_ms", "Normal işlem kararı"), ("riskli_karar_ms", "Riskli işlem kararı"), ("engelli_karar_ms", "Engelli kullanıcı kararı"),
                 ("guncelleme_ms", "Kara liste güncellemesi (PUT)"), ("guncelleme_etki_ms", "Güncelleme→ilk deny kararı")):
        s = o[k]; L.append(f"| {n} | {s['mean']} | {s['sd']} | {s['p50']} | {s['p95']} | {s['p99']} | {s['max']} |")
if os.path.exists(f"{DIR}/block_latency.json"):
    b = json.load(open(f"{DIR}/block_latency.json", encoding="utf8"))
    L.append("\n## Tespit-ve-engelleme gecikmesi (uçtan uca, n=%d)\n" % b["n"]); L.append("| Ort. | Std | p50 | p95 | Min | Maks |"); L.append("|---|---|---|---|---|---|")
    L.append(f"| {b['ort_ms']} | {b['sd_ms']} | {b['p50_ms']} | {b['p95_ms']} | {b['min_ms']} | {b['maks_ms']} |")
open(f"{DIR}/SUMMARY.md", "w", encoding="utf8").write("\n".join(L) + "\n"); print("\n".join(L))
