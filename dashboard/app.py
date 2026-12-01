"""Tableau de bord des alertes de fraude : interroge les tables Delta (gold) via Trino."""
import os
from datetime import timedelta, timezone

import pandas as pd
import streamlit as st
import trino

TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = int(os.getenv("TRINO_PORT", "8080"))
SCHEMA = "delta.fraud"
RULES = ["montant_eleve", "pays_inhabituel", "rafale", "voyage_impossible"]
WINDOWS = {"5 dernières minutes": 5, "15 dernières minutes": 15, "Dernière heure": 60, "Tout l'historique": None}

st.set_page_config(page_title="Détection de fraude", page_icon="🛡️", layout="wide")


@st.cache_resource
def get_conn():
    return trino.dbapi.connect(host=TRINO_HOST, port=TRINO_PORT, user="dashboard", catalog="delta", schema="fraud")


def query(sql: str) -> pd.DataFrame:
    cur = get_conn().cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return pd.DataFrame(rows, columns=[d[0] for d in cur.description])


def window_clause(t_ref, minutes):
    """Fenêtre relative à la dernière transaction connue (et non à l'heure actuelle : les données sont simulées)."""
    if minutes is None or t_ref is None:
        return "TRUE"
    start = (t_ref - timedelta(minutes=minutes)).astimezone(timezone.utc)
    return f"event_time >= from_iso8601_timestamp('{start.strftime('%Y-%m-%dT%H:%M:%S')}Z')"


def rules_clause(selected):
    if not selected or len(selected) == len(RULES):
        return "TRUE"
    return "(" + " OR ".join(f"reasons LIKE '%{r}%'" for r in selected) + ")"


st.title("🛡️ Alertes de fraude en temps réel")
st.caption("Source : tables Delta Lake (zone gold) interrogées avec Trino. "
           "Les numéros de carte sont pseudonymisés : seule une version masquée est affichée.")

with st.sidebar:
    st.header("Filtres")
    refresh = st.selectbox("Rafraîchissement", [5, 10, 30, 0], index=0,
                           format_func=lambda s: "désactivé" if s == 0 else f"toutes les {s} s")
    window_label = st.selectbox("Période", list(WINDOWS), index=2)
    min_score = st.slider("Score minimum", 0, 150, 40, step=10)
    chosen_rules = st.multiselect("Règles déclenchées", RULES, default=RULES)


@st.fragment(run_every=refresh if refresh > 0 else None)
def live_view(minutes, min_score, rules):
    try:
        t_ref = query(f"SELECT max(event_time) AS t FROM {SCHEMA}.gold_scores")["t"].iloc[0]
        t_ref = None if pd.isna(t_ref) else pd.Timestamp(t_ref).to_pydatetime()
    except Exception as exc:
        st.error("Impossible de lire les tables : Trino est-il démarré et les tables enregistrées "
                 "(`trino --file /init.sql`) ?")
        st.code(str(exc)[:500])
        return
    if t_ref is None:
        st.warning("Aucune transaction notée pour le moment. Lance les jobs Spark (bronze, silver, gold).")
        return

    w = window_clause(t_ref, minutes)
    filt = f"{w} AND score >= {int(min_score)} AND {rules_clause(rules)}"

    scored = query(f"SELECT count(*) AS n FROM {SCHEMA}.gold_scores WHERE {w}")["n"].iloc[0]
    kpi = query(f"SELECT count(*) AS n, max(score) AS smax FROM {SCHEMA}.gold_alerts WHERE {filt}").iloc[0]
    alerts, smax = int(kpi["n"]), kpi["smax"]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Transactions notées", f"{int(scored):,}".replace(",", " "))
    c2.metric("Alertes", f"{alerts:,}".replace(",", " "))
    c3.metric("Taux d'alerte", f"{100 * alerts / max(int(scored), 1):.1f} %")
    c4.metric("Score maximum", "-" if pd.isna(smax) else int(smax))
    st.caption(f"Dernière transaction : {t_ref:%Y-%m-%d %H:%M:%S} UTC · actualisé à "
               f"{pd.Timestamp.now(tz='UTC'):%H:%M:%S} UTC")

    left, right = st.columns(2)
    per_min = query(f"SELECT date_trunc('minute', event_time) AS minute, count(*) AS alertes "
                    f"FROM {SCHEMA}.gold_alerts WHERE {filt} GROUP BY 1 ORDER BY 1")
    with left:
        st.subheader("Alertes par minute")
        if per_min.empty:
            st.info("Aucune alerte sur cette période.")
        else:
            st.bar_chart(per_min.set_index("minute"))
    by_rule = query(f"SELECT t.rule AS regle, count(*) AS alertes FROM {SCHEMA}.gold_alerts "
                    f"CROSS JOIN UNNEST(split(reasons, ',')) AS t(rule) WHERE {filt} GROUP BY 1 ORDER BY 2 DESC")
    with right:
        st.subheader("Alertes par règle")
        if by_rule.empty:
            st.info("Aucune alerte sur cette période.")
        else:
            st.bar_chart(by_rule.set_index("regle"))

    st.subheader("Dernières alertes")
    df = query(f"SELECT event_time, card_masked, merchant, amount, currency, country, home_country, score, reasons "
               f"FROM {SCHEMA}.gold_alerts WHERE {filt} ORDER BY event_time DESC LIMIT 200")
    df = df.rename(columns={"event_time": "Heure", "card_masked": "Carte", "merchant": "Commerçant",
                            "amount": "Montant", "currency": "Devise", "country": "Pays",
                            "home_country": "Pays habituel", "score": "Score", "reasons": "Règles"})
    st.dataframe(df, hide_index=True)


live_view(WINDOWS[window_label], min_score, chosen_rules)
