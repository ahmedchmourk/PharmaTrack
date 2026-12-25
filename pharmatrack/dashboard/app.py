"""Tableau de bord PharmaTrack (Streamlit)."""
import json

import pandas as pd
import paho.mqtt.publish as mqtt_publish
import plotly.graph_objects as go
import streamlit as st

from pharmatrack.common import config as c, lake
from pharmatrack.common.reference import CITIES, SPEED_KMH, nearest_city
from pharmatrack.dashboard.live import LiveState

BLUE, ORANGE = "#257de0", "#f47230"
CRITICAL, INK = "#dc3c3d", "#666666"
KINDS = {"RUPTURE_CHAUD": "Rupture > 8 °C", "RISQUE_GEL": "Risque de gel < 2 °C"}

st.set_page_config(page_title="PharmaTrack", page_icon="❄️", layout="wide")


@st.cache_resource
def live() -> LiveState:
    return LiveState()


@st.cache_resource
def fs():
    return lake.filesystem()


@st.cache_data(ttl=20, show_spinner=False)
def gold(name: str) -> pd.DataFrame:
    """Lit une table Gold ; vide tant que le pipeline ne l'a pas produite."""
    for _ in range(3):                       # la table peut être en cours de réécriture
        try:
            return lake.read_parquet(fs(), f"gold/{name}")
        except (FileNotFoundError, OSError):
            continue
    return pd.DataFrame()


@st.cache_data(ttl=20, show_spinner=False)
def document(key: str) -> dict:
    try:
        return lake.read_json(fs(), key)
    except (FileNotFoundError, OSError):
        return {}


def style(fig: go.Figure, height=320, y=None, x=None, legend=False) -> go.Figure:
    fig.update_layout(height=height, margin=dict(l=8, r=8, t=8, b=8), plot_bgcolor="white",
                      showlegend=legend, legend=dict(orientation="h", y=1.12, x=0),
                      font=dict(color=INK, size=13), hovermode="closest")
    fig.update_xaxes(title=x, gridcolor="#ececec", zeroline=False)
    fig.update_yaxes(title=y, gridcolor="#ececec", zeroline=False)
    return fig


def number(value, digits=0, suffix="") -> str:
    return "–" if value is None or pd.isna(value) else f"{value:,.{digits}f}{suffix}".replace(",", " ").replace(".", ",")


def waiting():
    st.info("Première exécution du pipeline Spark en cours. Les résultats s'afficheront ici automatiquement.")


# ---------- Barre latérale : démonstration ----------
with st.sidebar:
    st.header("Démonstration")
    st.caption("Injecte une panne dans le simulateur de capteurs.")
    truck = st.selectbox("Camion", [f"TRK-{i + 1:03d}" for i in range(c.FLEET_SIZE)])
    labels = {"critique": "Arrêt du froid, porte ouverte (alerte en quelques minutes)",
              "rapide": "Panne rapide du compresseur", "lente": "Dégradation lente (2 h)",
              "porte": "Porte ouverte 20 min", "reparer": "Réparer le camion"}
    scenario = st.radio("Scénario", labels, format_func=labels.get)
    if st.button("Envoyer", type="primary", use_container_width=True):
        try:
            mqtt_publish.single(c.MQTT_COMMANDS, json.dumps({"truck_id": truck, "scenario": scenario}),
                                qos=1, hostname=c.MQTT_HOST, port=c.MQTT_PORT,
                                auth={"username": c.MQTT_USER, "password": c.MQTT_PASSWORD})
            st.success(f"Commande envoyée à {truck}")
        except Exception as error:
            st.error(f"Broker MQTT injoignable ({type(error).__name__})")

st.title("PharmaTrack")
st.caption("Suivi de la chaîne du froid entre 2 °C et 8 °C. Données de capteurs simulées.")
tab_live, tab_risk, tab_kpi, tab_model, tab_ops = st.tabs(
    ["Flotte en direct", "Risque à 2 h", "Indicateurs", "Modèle", "Qualité et supervision"])


# ---------- Flotte en direct (hot path) ----------
@st.fragment(run_every=5)
def live_view():
    latest, alerts = live().snapshot()
    opened = [a for a in alerts if a["status"] == "OUVERTE"]
    if not latest:
        st.info("En attente des premières mesures (une fenêtre d'agrégation dure 1 minute).")
        return
    df = pd.DataFrame(latest).sort_values("truck_id")
    hot = {a["truck_id"] for a in opened}
    a, b, d, e = st.columns(4)
    a.metric("Camions connectés", len(df))
    b.metric("Alertes ouvertes", len(opened))
    d.metric("Température moyenne", number(df.temp_mean.mean(), 1, " °C"))
    e.metric("Dernière mesure", pd.to_datetime(df.window_end_ms.max(), unit="ms").strftime("%H:%M UTC"))
    for alert in opened:
        when = pd.to_datetime(alert["opened_ms"], unit="ms").strftime("%H:%M:%S")
        st.error(f"**{alert['truck_id']}** · {KINDS[alert['kind']]} · {number(alert['temperature'], 1)} °C à {when} UTC", icon="🚨")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Position des camions")
        # Carte dessinée sans fond de tuiles : aucun service externe ni clé d'API
        fig = go.Figure(go.Scatter(
            x=[v[1] for v in CITIES.values()], y=[v[0] for v in CITIES.values()], text=list(CITIES),
            mode="markers+text", textposition="bottom center", name="Villes desservies",
            marker=dict(size=9, color="#c4c4c4", symbol="square"), hoverinfo="skip"))
        for state, color, size in (("Camion conforme", BLUE, 11), ("Camion en alerte", CRITICAL, 17)):
            part = df[df.truck_id.isin(hot) == (color == CRITICAL)]
            fig.add_scatter(x=part.lon, y=part.lat, name=state, text=part.truck_id, mode="markers",
                            customdata=part[["temp_mean", "speed_kmh"]],
                            marker=dict(size=size, color=color, line=dict(color="white", width=2)),
                            hovertemplate="<b>%{text}</b><br>%{customdata[0]:.1f} °C<br>%{customdata[1]:.0f} km/h<extra></extra>")
        style(fig, 430, x="Longitude", y="Latitude", legend=True)
        fig.update_xaxes(range=[-10.6, -4.2])
        fig.update_yaxes(range=[29.8, 36.4], scaleanchor="x", scaleratio=1.19)
        st.plotly_chart(fig, use_container_width=True, key="map")
    with right:
        st.subheader("Température par camion")
        fig = go.Figure(go.Scatter(
            x=df.temp_mean, y=df.truck_id, mode="markers",
            marker=dict(size=11, color=[CRITICAL if t in hot else BLUE for t in df.truck_id]),
            hovertemplate="<b>%{y}</b> %{x:.2f} °C<extra></extra>"))
        for limit in (c.TEMP_MIN, c.TEMP_MAX):
            fig.add_vline(x=limit, line=dict(color=INK, width=1, dash="dash"),
                          annotation_text=f"{limit:.0f} °C", annotation_position="top")
        fig.update_xaxes(range=[min(0, df.temp_mean.min() - 1), max(10, df.temp_mean.max() + 1)])
        fig.update_yaxes(autorange="reversed", dtick=1)
        style(fig, 430, x="°C").update_layout(margin=dict(t=28))
        st.plotly_chart(fig, use_container_width=True, key="temps")

    ids = list(df.truck_id)
    default = ids.index(opened[-1]["truck_id"]) if opened and opened[-1]["truck_id"] in ids else 0
    chosen = st.selectbox("Historique d'un camion (3 dernières heures)", ids, index=default, key="hist")
    s = pd.DataFrame(live().series(chosen))
    s["heure"] = pd.to_datetime(s.window_start_ms, unit="ms")
    fig = go.Figure(go.Scatter(x=s.heure, y=s.temp_mean, mode="lines+markers", line=dict(color=BLUE, width=2),
                               marker=dict(size=5), hovertemplate="%{x|%H:%M} · %{y:.2f} °C<extra></extra>"))
    fig.add_hline(y=c.TEMP_MAX, line=dict(color=CRITICAL, width=1, dash="dash"),
                  annotation_text="seuil 8 °C", annotation_position="top left")
    st.plotly_chart(style(fig, 260, y="°C"), use_container_width=True, key="serie")
    if alerts:
        table = pd.DataFrame(alerts).sort_values("opened_ms", ascending=False)
        table["Début (UTC)"] = pd.to_datetime(table.opened_ms, unit="ms").dt.strftime("%d/%m %H:%M:%S")
        table["Type"] = table.kind.map(KINDS)
        table["Durée (min)"] = (table["duration_s"] / 60).round(1) if "duration_s" in table else None
        st.subheader("Journal des alertes")
        st.dataframe(table.rename(columns={"truck_id": "Camion", "status": "État", "temperature": "°C à l'ouverture"})
                     [["Début (UTC)", "Camion", "Type", "État", "°C à l'ouverture", "Durée (min)"]],
                     hide_index=True, use_container_width=True)


with tab_live:
    live_view()


# ---------- Prédictions et redirection ----------
@st.fragment(run_every=20)
def risk_view():
    p = gold("predictions")
    if p.empty:
        return waiting()
    p = p.sort_values("score_risque", ascending=False)
    threshold = float(p.seuil.iloc[0])
    st.caption(f"Score de risque de rupture dans les 2 heures (0 à 100, à lire comme un classement, pas comme une probabilité). "
               f"Seuil d'action : {100 * threshold:.0f}. "
               f"Calcul de {pd.to_datetime(p.calcule_le.max()).strftime('%H:%M')} UTC.")
    colors = [CRITICAL if b else ORANGE if r else BLUE for b, r in zip(p.is_breach, p.a_risque)]
    fig = go.Figure(go.Bar(x=100 * p.score_risque, y=p.truck_id, orientation="h", marker=dict(color=colors, cornerradius=4),
                           hovertemplate="<b>%{y}</b> %{x:.0f}<extra></extra>"))
    fig.add_vline(x=100 * threshold, line=dict(color=INK, width=1, dash="dash"), annotation_text="seuil", annotation_position="top")
    fig.update_xaxes(range=[0, 100])
    fig.update_yaxes(autorange="reversed", dtick=1)
    left, right = st.columns([3, 2])
    style(fig, 480).update_layout(margin=dict(t=28))
    left.plotly_chart(fig, use_container_width=True, key="risk")
    with right:
        st.subheader("Redirections proposées")
        act = p[p.a_risque | p.is_breach]
        if act.empty:
            st.success("Aucun camion au-dessus du seuil.", icon="✅")
        for r in act.itertuples():
            city, km = nearest_city(r.lat, r.lon)
            km *= 1.25
            state = "déjà en rupture" if r.is_breach else f"score {100 * r.score_risque:.0f}"
            cargo = f"{r.product}, {number(r.cargo_value_mad)} MAD. " if isinstance(r.product, str) else "À l'arrêt, hors trajet. "
            st.warning(f"**{r.truck_id}** ({state}). {cargo}"
                       f"Site réfrigéré le plus proche : **{CITIES[city][3]}**, {city}, "
                       f"{km:.0f} km (environ {km / SPEED_KMH * 60:.0f} min).", icon="⚠️")
        st.caption("Rouge : déjà en rupture. Orange : au-dessus du seuil. Bleu : normal.")


with tab_risk:
    risk_view()


# ---------- KPI ----------
@st.fragment(run_every=60)
def kpi_view():
    daily, trucks, episodes = gold("kpi_daily"), gold("kpi_truck"), gold("kpi_episodes")
    zones, routes = gold("kpi_zones"), gold("kpi_routes")
    if daily.empty or trucks.empty:
        return waiting()
    total = daily.minutes_mesurees.sum()
    a, b, d, e = st.columns(4)
    a.metric("Conformité thermique", number((daily.taux_conformite_pct * daily.minutes_mesurees).sum() / total, 2, " %"))
    b.metric("Ruptures", number(len(episodes)))
    d.metric("Durée médiane d'une rupture", number(episodes.duree_min.median() if len(episodes) else None, 0, " min"))
    e.metric("Heures en rupture", number(daily.minutes_rupture.sum() / 60, 0, " h"))
    st.subheader("Conformité quotidienne de la flotte")
    daily = daily.sort_values("jour")
    fig = go.Figure(go.Scatter(x=daily.jour, y=daily.taux_conformite_pct, mode="lines+markers",
                               line=dict(color=BLUE, width=2), marker=dict(size=8),
                               hovertemplate="%{x|%d/%m} · %{y:.2f} %<extra></extra>"))
    st.plotly_chart(style(fig, 260, y="% du temps conforme"), use_container_width=True, key="daily")
    left, right = st.columns(2)
    with left:
        st.subheader("Conformité et âge du groupe froid")
        fig = go.Figure(go.Scatter(x=trucks.fridge_age_years, y=trucks.taux_conformite_pct, mode="markers",
                                   text=trucks.truck_id, marker=dict(size=11, color=BLUE, line=dict(color="white", width=2)),
                                   hovertemplate="<b>%{text}</b><br>%{x:.1f} ans · %{y:.2f} %<extra></extra>"))
        st.plotly_chart(style(fig, y="% conforme", x="Âge (années)"), use_container_width=True, key="age")
    with right:
        st.subheader("Zones les plus exposées")
        z = (zones.groupby("zone")[["minutes_rupture", "minutes_mesurees"]].sum()
             .assign(taux=lambda x: 100 * x.minutes_rupture / x.minutes_mesurees).sort_values("taux").reset_index())
        fig = go.Figure(go.Bar(x=z.taux, y=z.zone, orientation="h", marker=dict(color=BLUE, cornerradius=4),
                               hovertemplate="<b>%{y}</b> %{x:.2f} % du temps<extra></extra>"))
        st.plotly_chart(style(fig, x="% du temps en rupture"), use_container_width=True, key="zones")
    with st.expander("Tableau par camion"):
        st.dataframe(trucks.sort_values("taux_conformite_pct"), hide_index=True, use_container_width=True)
    with st.expander("Alertes Edge par camion (temps réel)"):
        st.dataframe(gold("kpi_alerts"), hide_index=True, use_container_width=True)
    with st.expander("Liaisons : durée réelle et retard"):
        st.dataframe(routes, hide_index=True, use_container_width=True)
    with st.expander("Dernières ruptures"):
        st.dataframe(episodes.sort_values("debut", ascending=False).head(50), hide_index=True, use_container_width=True)


with tab_kpi:
    kpi_view()


# ---------- Modèle ----------
@st.fragment(run_every=60)
def model_view():
    m = document("models/metrics.json")
    if not m:
        return waiting()
    t, base = m["test"], m["reference_seuil_temperature"]
    st.caption(f"Random Forest évalué sur une période jamais vue, du {m['periodes']['test'][0][:10]} au {m['periodes']['test'][1][:10]}.")
    a, b, d, e = st.columns(4)
    a.metric("Ruptures annoncées", f"{t['annoncees']} / {t['ruptures']}",
             help="Ruptures précédées d'au moins 1 h conforme, avec une alerte encore active juste avant")
    b.metric("Avance médiane", number(t["avance_mediane_min"], 1, " min"))
    d.metric("Précision", number(100 * t["precision"], 0, " %"))
    e.metric("Temps sain en fausse alerte", number(100 * t["taux_fausse_alerte"], 1, " %"))
    st.subheader("Comparaison sur la même période de test")
    st.dataframe(pd.DataFrame([
            {"Méthode": name, "PR-AUC": round(r["pr_auc"], 3), "ROC-AUC": round(r["roc_auc"], 3),
             "Rappel": number(r.get("rappel"), 2),
             "Précision": number(r.get("precision"), 2),
             "Ruptures annoncées": f"{r['annoncees']} / {r['ruptures']}" if "ruptures" in r else "–"}
        for name, r in (("Random Forest, découpage chronologique", t),
                            ("Référence : seuil sur la température", base),
                            ("Découpage aléatoire (fuite, non retenu)", m["decoupage_aleatoire_fuite"]))]),
        hide_index=True, use_container_width=True)
    st.caption("Le découpage aléatoire mélange passé et futur : son score ne reflète pas l'usage réel.")
    left, right = st.columns(2)
    with left:
        st.subheader("Périodes")
        st.dataframe(pd.DataFrame([{"Période": k, "Début": v[0], "Fin": v[1], "Lignes": m["lignes"][k]}
                                   for k, v in m["periodes"].items()]), hide_index=True, use_container_width=True)
    with right:
        st.subheader("Variables les plus utiles")
        top = list(m["importances"].items())[:10][::-1]
        fig = go.Figure(go.Bar(x=[v for _, v in top], y=[k for k, _ in top], orientation="h",
                               marker=dict(color=BLUE, cornerradius=4), hovertemplate="%{y} : %{x:.3f}<extra></extra>"))
        st.plotly_chart(style(fig, 380, x="Importance"), use_container_width=True, key="imp")


with tab_model:
    model_view()


# ---------- Qualité et supervision ----------
@st.fragment(run_every=30)
def ops_view():
    quality, status = gold("quality"), document("gold/pipeline_status.json")
    if quality.empty:
        return waiting()
    q = quality.groupby("resultat")["count"].sum()
    rejected = q.drop("valide", errors="ignore").sort_values()
    a, b = st.columns(2)
    a.metric("Lignes contrôlées", number(q.sum()))
    b.metric("Mises en quarantaine", number(rejected.sum()), help="Conservées dans silver/quarantine avec leur motif")
    left, right = st.columns(2)
    with left:
        st.subheader("Motifs de rejet")
        fig = go.Figure(go.Bar(x=rejected.values, y=rejected.index, orientation="h", text=rejected.values,
                               marker=dict(color=BLUE, cornerradius=4), hovertemplate="%{y} : %{x}<extra></extra>"))
        st.plotly_chart(style(fig), use_container_width=True, key="quality")
    with right:
        st.subheader("Dernier passage du pipeline")
        if status:
            st.caption(f"Mode {status['mode']}, terminé le {status['termine_le'][:19]} UTC")
            steps = status["durees_s"]
            fig = go.Figure(go.Bar(x=list(steps.values())[::-1], y=list(steps)[::-1], orientation="h",
                                   marker=dict(color=BLUE, cornerradius=4), hovertemplate="%{y} : %{x:.1f} s<extra></extra>"))
            st.plotly_chart(style(fig, 290, x="secondes"), use_container_width=True, key="steps")


with tab_ops:
    ops_view()
