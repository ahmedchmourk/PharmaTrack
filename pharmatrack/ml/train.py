"""A6 — Random Forest : score de risque d'une rupture thermique dans les 2 prochaines heures.

Évaluation strictement chronologique (70 % / 15 % / 15 %), avec 2 h supprimées à
chaque frontière : sans cet embargo, la cible des dernières lignes
d'entraînement serait calculée avec des mesures de la période suivante.
"""
import io
import time

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import (average_precision_score, confusion_matrix, precision_score,
                             recall_score, roc_auc_score)

from ..common import config as c, lake
from ..processing.features import FEATURES

log = c.get_logger("ml")
MODEL_KEY, METRICS_KEY = "models/random_forest.joblib", "models/metrics.json"
MAX_FALSE_ALARM = 0.05
GRID = [{"max_depth": 8, "min_samples_leaf": 50}, {"max_depth": 12, "min_samples_leaf": 20},
        {"max_depth": 16, "min_samples_leaf": 10}]


def chronological_split(df: pd.DataFrame, train=0.70, val=0.15, embargo_s: int = c.HORIZON_S):
    t0, t1 = df["ts"].min(), df["ts"].max()
    cut1, cut2 = t0 + (t1 - t0) * train, t0 + (t1 - t0) * (train + val)
    return (df[df.ts < cut1 - embargo_s], df[(df.ts >= cut1) & (df.ts < cut2 - embargo_s)],
            df[df.ts >= cut2])


def make_model(**params):
    return RandomForestClassifier(n_estimators=120, class_weight="balanced_subsample",
                                  max_features="sqrt", n_jobs=4, random_state=c.SEED, **params)


def threshold_at_false_alarm(y, p) -> float:
    """Seuil fixé sur la validation : au plus 5 % du temps sain déclenche une fausse alerte."""
    return float(np.quantile(np.asarray(p)[np.asarray(y) == 0], 1 - MAX_FALSE_ALARM))


def scores(y, p, threshold) -> dict:
    hat = p >= threshold
    tn, fp, fn, tp = confusion_matrix(y, hat, labels=[0, 1]).ravel()
    return {"roc_auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p),
            "precision": precision_score(y, hat, zero_division=0), "rappel": recall_score(y, hat),
            "taux_fausse_alerte": float(fp / (fp + tn)),
            "matrice": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)}}


def episode_scores(test: pd.DataFrame, p, threshold) -> dict:
    """Vue métier, volontairement stricte, par rupture et non par minute.

    On retient les ruptures précédées d'au moins 1 h sans dépassement. Une rupture
    est « annoncée » si l'alerte est encore active à la dernière mesure qui la
    précède ; l'avance est la durée ininterrompue de cette alerte.
    """
    df = test.assign(hat=p >= threshold).sort_values(["truck_id", "ts"])
    leads, total = [], 0
    for _, g in df[df.label == 1].groupby("truck_id"):
        for _, e in g.groupby((g.ts.diff() > 600).cumsum()):    # un trou sépare deux ruptures
            if e.ts.max() - e.ts.min() < 3300:
                continue
            total += 1
            active = e.hat[::-1].cummin()
            if active.iloc[0]:
                leads.append((e.ts.max() - e.ts[active[active].index].min()) / 60)
    return {"ruptures": total, "annoncees": len(leads),
            "avance_mediane_min": float(np.median(leads)) if leads else None}


def load_dataset(fs) -> pd.DataFrame:
    import pyarrow.dataset as ds
    columns = ["truck_id", "ts", "label", "is_breach", *FEATURES]
    df = lake.read_parquet(fs, "gold/features", columns=columns, filter=~ds.field("label").is_null())
    # On prédit l'ARRIVÉE d'une rupture : les minutes déjà en rupture sont exclues.
    df = df[~df.is_breach & (df.ts // 60 % 5 == 0)].dropna(subset=FEATURES)
    return df.sort_values("ts").reset_index(drop=True)


def train(fs) -> dict:
    started = time.time()
    df = load_dataset(fs)
    tr, va, te = chronological_split(df)
    log.info("jeu : %d lignes (train %d, val %d, test %d)", len(df), len(tr), len(va), len(te))

    trials = []
    for params in GRID:
        model = make_model(**params).fit(tr[FEATURES], tr.label)
        p = model.predict_proba(va[FEATURES])[:, 1]
        trials.append((average_precision_score(va.label, p), params, model, p))
        log.info("%s -> PR-AUC validation %.3f", params, trials[-1][0])
    val_ap, params, model, p_val = max(trials, key=lambda t: t[0])
    threshold = threshold_at_false_alarm(va.label, p_val)
    p_test = model.predict_proba(te[FEATURES])[:, 1]

    # Référence sans IA : plus la température est haute, plus le risque est jugé élevé
    base_threshold = threshold_at_false_alarm(va.label, va.temp_max_60m.to_numpy())
    base = te.temp_max_60m.to_numpy()

    # Démonstration de la fuite : même modèle entraîné sur un tirage aléatoire de toutes
    # les périodes, puis évalué sur les lignes restantes de la MÊME période de test
    mask = np.random.default_rng(c.SEED).random(len(df)) < 0.85
    leaky = make_model(**params).fit(df[mask][FEATURES], df[mask].label)
    held = df[~mask & (df.ts >= te.ts.min())]
    p_leaky = leaky.predict_proba(held[FEATURES])[:, 1]

    when = lambda d: [str(pd.to_datetime(d.ts.min(), unit="s")), str(pd.to_datetime(d.ts.max(), unit="s"))]
    metrics = {
        "horizon_h": 2, "parametres": {"n_estimators": 120, **params}, "seuil": threshold,
        "periodes": {"train": when(tr), "validation": when(va), "test": when(te)},
        "lignes": {"train": len(tr), "validation": len(va), "test": len(te)},
        "taux_positifs_test": float(te.label.mean()), "pr_auc_validation": val_ap,
        "test": {**scores(te.label, p_test, threshold), **episode_scores(te, p_test, threshold)},
        "reference_seuil_temperature": {**scores(te.label, base, base_threshold),
                                        **episode_scores(te, base, base_threshold)},
        "decoupage_aleatoire_fuite": {"pr_auc": average_precision_score(held.label, p_leaky),
                                      "roc_auc": roc_auc_score(held.label, p_leaky)},
        "importances": dict(sorted(zip(FEATURES, map(float, model.feature_importances_)),
                                   key=lambda kv: -kv[1])),
        "duree_s": round(time.time() - started, 1), "entraine_le": pd.Timestamp.now(tz="UTC"),
    }
    buffer = io.BytesIO()
    joblib.dump({"model": model, "features": FEATURES, "threshold": threshold}, buffer)
    lake.write_bytes(fs, MODEL_KEY, buffer.getvalue())
    lake.write_json(fs, METRICS_KEY, metrics)
    log.info("test : PR-AUC %.3f, rappel %.2f, précision %.2f", metrics["test"]["pr_auc"],
             metrics["test"]["rappel"], metrics["test"]["precision"])
    return metrics


if __name__ == "__main__":
    train(lake.filesystem())
