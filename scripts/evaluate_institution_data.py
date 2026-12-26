#!/usr/bin/env python3
"""Kurumdan gelen 7 alanlı Excel dosyasından tezdeki çevrimdışı bulguları üretir.

Kullanım: python evaluate_institution_data.py VERI.xlsx CIKTI_KLASORU
Yalnızca dosyada bulunan alanlar kullanılır: oid, payment_amount, currency, is_approved_3d,
is_approved, err_msg, is_tc40_cb. Müşteri kimliği bulunmadığından bölme kayıt düzeyindedir.
Çıktılar yalnızca toplu sayılar içerir.
"""
import json, sys, warnings
import numpy as np, pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, matthews_corrcoef, roc_auc_score, roc_curve
from sklearn.model_selection import StratifiedKFold, train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.tree import DecisionTreeClassifier

warnings.filterwarnings("ignore")
SEED, N_BOOT, CV_SEEDS = 2026, 1000, range(10)
KUR = {"TL": 1.0, "USD": 48.7499, "EUR": 55.6521, "GBP": 64.7052}  # TCMB döviz alış, 23.09.2026
NUM, CAT = ["log_amount", "is_3d", "frac_edge"], ["currency"]


def load(path):
    d = pd.read_excel(path)
    d = d.rename(columns={"payment_amount": "amount", "is_approved_3d": "is_3d"})
    d["y"] = d["is_tc40_cb"].astype(int)
    return d


def features(d, tl):
    d = d.copy()
    if tl:
        d["amount"] = d["amount"] * d["currency"].map(KUR)
    d["log_amount"] = np.log1p(d["amount"])
    f = d["amount"] - np.floor(d["amount"])
    d["frac_edge"] = ((d["amount"] > 500) & ((f > 0.98) | (f < 0.02))).astype(int)
    return d


def core(d, k19=False):
    """K1-K4 ve K16. K15 sepet adedi gerektirir; bu alan kurum verisinde yoktur."""
    no3d, fx = d["is_3d"] == 0, d["currency"].isin(["USD", "GBP"])
    s = 40 * (d.amount > 5000) + 80 * (no3d & (d.amount > 1000)) + 50 * (fx & (d.amount > 2000)) \
        + 100 * (d.amount > 25000) + 30 * d.frac_edge
    if k19:
        s = s + 90 * (no3d & (d.currency != "TL"))
    return np.minimum(100, s).to_numpy(float)


def pre(scale):
    return ColumnTransformer([("n", StandardScaler() if scale else "passthrough", NUM),
                              ("c", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CAT)])


MODELS = {
    "Lojistik regresyon": lambda: make_pipeline(pre(True), LogisticRegression(C=1.0, class_weight="balanced", max_iter=2000)),
    "Karar ağacı": lambda: make_pipeline(pre(False), DecisionTreeClassifier(max_depth=3, min_samples_leaf=50, class_weight="balanced", random_state=0)),
    "Gradyan artırma": lambda: make_pipeline(pre(False), HistGradientBoostingClassifier(max_depth=3, learning_rate=0.05, max_iter=200, early_stopping=False, random_state=0)),
}


def summary(y, s, thr):
    rng = np.random.RandomState(0); a = []
    for _ in range(N_BOOT):
        i = rng.randint(0, len(y), len(y)); a.append(roc_auc_score(y[i], s[i]))
    fpr, tpr, _ = roc_curve(y, s); p = s >= thr
    tp, fp, fn, tn = (int(v) for v in ((p & (y == 1)).sum(), (p & (y == 0)).sum(), (~p & (y == 1)).sum(), (~p & (y == 0)).sum()))
    return dict(auc=roc_auc_score(y, s), ci=list(np.percentile(a, [2.5, 97.5])), ap=average_precision_score(y, s),
                tpr_fpr10=float(np.interp(.10, fpr, tpr)), thr=float(thr), tp=tp, fp=fp, fn=fn, tn=tn,
                tpr=tp / (tp + fn), fpr=fp / (fp + tn), precision=tp / (tp + fp), mcc=matthews_corrcoef(y, p))


def paired(y, a, b, n=N_BOOT):
    """Aynı yeniden örneklemede iki skorun AUC farkı (a - b): [fark, %2,5, %97,5]."""
    rng = np.random.RandomState(0); v = []
    for _ in range(n):
        i = rng.randint(0, len(y), len(y)); v.append(roc_auc_score(y[i], a[i]) - roc_auc_score(y[i], b[i]))
    return [roc_auc_score(y, a) - roc_auc_score(y, b), *np.percentile(v, [2.5, 97.5])]


def evaluate(d, cv=True):
    y = d.y.to_numpy(); idx = np.arange(len(d))
    tr, te = train_test_split(idx, test_size=0.30, random_state=SEED, stratify=y)
    X = d[NUM + CAT]; out = dict(n=len(d), n_train=len(tr), n_test=len(te), test_pos=int(y[te].sum()), models={})
    m = out["models"]; r = np.random.RandomState(1).rand(len(te))
    S = {"Rastgele": r}
    m["Rastgele"] = summary(y[te], r, np.median(r))
    m["GBP kuralı"] = summary(y[te], (d.currency == "GBP").to_numpy(float)[te], .5)
    folds = [f for s in CV_SEEDS for f in StratifiedKFold(5, shuffle=True, random_state=s).split(X, y)] if cv else []
    for name, k19 in (("Kural çekirdeği", False), ("Kural çekirdeği + K19", True)):
        s = core(d, k19); S[name] = np.asarray(s)[te]; m[name] = summary(y[te], s[te], 70)
        if cv:
            a = [roc_auc_score(y[q], s[q]) for _, q in folds]; m[name].update(cv=np.mean(a), cv_sd=np.std(a))
    for name, f in MODELS.items():
        oof = np.zeros(len(tr))
        for p, q in StratifiedKFold(5, shuffle=True, random_state=0).split(X.iloc[tr], y[tr]):
            oof[q] = f().fit(X.iloc[tr[p]], y[tr[p]]).predict_proba(X.iloc[tr[q]])[:, 1]
        fpr, tpr, th = roc_curve(y[tr], oof); g = f().fit(X.iloc[tr], y[tr])
        S[name] = g.predict_proba(X.iloc[te])[:, 1]
        m[name] = summary(y[te], S[name], th[np.argmax(tpr - fpr)])
        if cv:
            a = [roc_auc_score(y[q], f().fit(X.iloc[p], y[p]).predict_proba(X.iloc[q])[:, 1]) for p, q in folds]
            m[name].update(cv=np.mean(a), cv_sd=np.std(a))
        if name == "Lojistik regresyon":
            out["lr_coef"] = dict(zip(g[0].get_feature_names_out(), g[1].coef_[0]))
    k = S["Kural çekirdeği"]
    out["eslesik_auc_farki"] = {f"{n} - Kural çekirdeği": paired(y[te], S[n], k) for n in S if n != "Kural çekirdeği"}
    out["eslesik_auc_farki"]["Gradyan artırma - Lojistik regresyon"] = paired(y[te], S["Gradyan artırma"], S["Lojistik regresyon"])
    a = []
    for s in range(10):
        yp = np.random.RandomState(s).permutation(y[tr])
        a.append(roc_auc_score(y[te], MODELS["Lojistik regresyon"]().fit(X.iloc[tr], yp).predict_proba(X.iloc[te])[:, 1]))
    out["karistirilmis_etiket_auc"] = [np.mean(a), np.std(a)]
    return out


def describe(d, tl):
    """Tezde geçen betimsel oranlar."""
    a = d[d.is_approved == 1]; r = d[d.is_approved == 0]
    rate = lambda g: [int(len(g)), int(g.y.sum()), float(g.y.mean())]
    o = dict(tum=rate(d), onayli=rate(a), reddedilen=rate(r), reddedilen_3dsiz=int((r.is_3d == 0).sum()),
             para={k: rate(g) for k, g in d.groupby("currency")}, para_onayli={k: rate(g) for k, g in a.groupby("currency")},
             d3={int(k): rate(g) for k, g in d.groupby("is_3d")}, d3_onayli={int(k): rate(g) for k, g in a.groupby("is_3d")},
             para_onayli_tl5000={k: rate(g[g.amount * KUR[k] > 5000]) for k, g in a.groupby("currency")},
             gt5000=rate(a[a.amount > 5000]), gt25000=rate(a[a.amount > 25000]))
    t = a[a.currency == "TL"]
    o.update(tl_gt5000=rate(t[t.amount > 5000]), tl_gt25000=rate(t[t.amount > 25000]), tl_log_auc=roc_auc_score(t.y, np.log1p(t.amount)),
             tekil_auc={"log_amount": roc_auc_score(a.y, np.log1p(a.amount)), "is_3d": roc_auc_score(a.y, a.is_3d)},
             k19=rate(a[(a.is_3d == 0) & (a.currency != "TL")]))
    return o


if __name__ == "__main__":
    src, dst = sys.argv[1:3]; raw = load(src)
    out = {"betimsel": describe(raw, False)}
    for tl in (False, True):
        d = features(raw, tl); key = "tl" if tl else "ham"
        out[key] = evaluate(d[d.is_approved == 1].reset_index(drop=True))
    out["tum_kayitlar_ham"] = evaluate(features(raw, False), cv=False)
    json.dump(out, open(f"{dst}/institution_data_results.json", "w", encoding="utf8"), ensure_ascii=False, indent=1, default=float)
