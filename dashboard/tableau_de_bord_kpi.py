"""Tableau de bord des KPI du pipeline ETL CheckIt.AI (étape 6).

Lancement (depuis la racine du projet, Docker démarré pour Airflow et la base) :
    streamlit run dashboard/tableau_de_bord_kpi.py
puis ouvrir http://localhost:8501

Organisation de la page, du plus général au plus détaillé :
1. un BANDEAU d'état global (vert / orange / rouge) et ce qu'il faut faire ;
2. les 4 chiffres clés ;
3. un onglet par famille de KPI (précision, rapidité, coût) : une carte par KPI, puis les graphiques ;
4. l'historique des runs et le journal des alertes.

Le calcul des KPI n'est PAS ici : il est dans app/monitoring/ (testé), comme les seuils
(config/monitoring.yaml). Cette page ne fait que mettre en forme.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

# Rendre importables app/ (racine du projet) et graphiques.py (ce dossier)
RACINE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(RACINE), str(Path(__file__).resolve().parent)]

import graphiques as g  # noqa: E402
from app.monitoring.alertes import lit_alertes  # noqa: E402
from app.monitoring.collecte import charge_config, collecte_tout  # noqa: E402
from app.monitoring.kpi import (ALERTE, ATTENTION, INCONNU, OK, etat_global, evalue_tous,  # noqa: E402
                                historique_kpi, historique_runs, valeurs_courantes)

st.set_page_config(page_title="CheckIt.AI · KPI du pipeline", page_icon="📊", layout="wide")

FAMILLES = {"precision": "🎯 Précision", "rapidite": "⏱️ Rapidité", "cout": "💰 Coût"}
TYPES_ALERTE = {"echec_tache": "Tâche en échec", "nouvelle_tentative": "Nouvelle tentative",
                "seuil_kpi": "Seuil dépassé"}
NOMS_TACHES = {  # noms techniques Airflow -> noms lisibles
    "extraction.extraction_fakeddit": "Collecte Fakeddit", "extraction.extraction_factcheck": "Collecte Fact Check",
    "extraction.extraction_rss": "Collecte RSS", "transformation.lecture": "Lecture",
    "transformation.nettoyage": "Nettoyage", "transformation.labels": "Labels",
    "transformation.images": "Téléchargement des images", "transformation.colonnes": "Colonnes dérivées",
    "transformation.controles_qualite": "Contrôles qualité", "chargement.export_fichiers": "Export des fichiers",
    "chargement.chargement_postgres": "Chargement en base", "chargement.verification_chargement": "Vérification",
}


# =============================================================================
# Données (mises en cache 60 s : la page reste rapide, les données restent fraîches)
# =============================================================================
@st.cache_data(ttl=60, show_spinner="Lecture des données du pipeline…")
def donnees_du_pipeline():
    config = charge_config()
    maintenant = datetime.now(timezone.utc)
    donnees = collecte_tout(config, RACINE)
    valeurs = valeurs_courantes(donnees, config, maintenant)
    return config, donnees, valeurs, maintenant


def locale(date) -> datetime | None:
    """Date (Python ou pandas) -> datetime à l'heure de ce poste (les données sont en UTC)."""
    if date is None or pd.isna(date):
        return None
    if isinstance(date, pd.Timestamp):
        date = date.to_pydatetime()       # pandas ne sait pas convertir vers le fuseau du poste
    return date.astimezone()


def heure_locale(date, avec_annee: bool = False) -> str:
    date = locale(date)
    return date.strftime("%d/%m/%Y %H:%M" if avec_annee else "%d/%m %H:%M") if date else "—"


def libelle_run(run_id: str, date: datetime | None) -> str:
    """Nom court d'un run pour les axes : date + type (planifié / manuel)."""
    type_run = "planifié" if run_id.startswith("scheduled") else "manuel"
    return f"{heure_locale(date)} ({type_run})"


def texte_seuils(r) -> str:
    signe = "<" if r.sens == "min" else ">"
    return (f"🟠 si {signe} {g.nombre(r.attention)} {r.unite} · 🔴 si {signe} {g.nombre(r.alerte)} {r.unite}"
            if r.attention != r.alerte else f"🔴 dès que {signe} {g.nombre(r.alerte)} {r.unite}")


config, donnees, valeurs, maintenant = donnees_du_pipeline()
resultats = evalue_tous(valeurs, config)
historique = pd.DataFrame(historique_kpi(donnees))
runs = pd.DataFrame(historique_runs(donnees))
precedent = historique.iloc[-2] if len(historique) >= 2 else None

# =============================================================================
# Barre latérale : actualisation, état des sources, légende
# =============================================================================
with st.sidebar:
    st.markdown("### CheckIt.AI")
    st.caption(f"Données lues le {heure_locale(maintenant, True)}")
    if st.button("🔄 Actualiser", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.markdown("#### Sources des données")
    sources = [("Bilans des runs (fichiers)", None if donnees["bilans"] else "aucun bilan trouvé"),
               ("Airflow (historique des runs)", donnees["erreurs"].get("airflow")),
               ("Base PostgreSQL", donnees["erreurs"].get("base"))]
    for nom, erreur in sources:
        st.markdown(f"{'✅' if erreur is None else '⚠️'} {nom}" + (f"  \n<small>{erreur}</small>" if erreur else ""),
                    unsafe_allow_html=True)
    if donnees["erreurs"]:
        st.caption("Une source indisponible n'empêche pas l'affichage : les KPI qui en dépendent "
                   "sont marqués « Pas de mesure ».")

    st.markdown("#### Comment lire les couleurs")
    for etat in (OK, ATTENTION, ALERTE, INCONNU):
        st.markdown(f"{g.ICONE_ETAT[etat]} **{g.LIBELLE_ETAT[etat]}**")
    st.caption("Les seuils sont définis dans config/monitoring.yaml.")

# =============================================================================
# 1. Bandeau d'état global
# =============================================================================
st.title("📊 Pipeline de données CheckIt.AI")
st.caption("Suivi de la chaîne qui collecte, nettoie et charge chaque jour les publications (texte + image) "
           "utilisées pour entraîner le détecteur de fausses informations.")

etat = etat_global(resultats)
rouges = [r for r in resultats if r.etat == ALERTE]
oranges = [r for r in resultats if r.etat == ATTENTION]
if etat == OK:
    st.success("**Tout fonctionne normalement.** Tous les indicateurs mesurés sont dans les limites prévues.", icon="🟢")
elif etat == ATTENTION:
    st.warning(f"**À surveiller :** {len(oranges)} indicateur(s) s'approche(nt) de leur limite. "
               "Aucune action urgente.", icon="🟠")
elif etat == ALERTE:
    st.error(f"**Action requise :** {len(rouges)} indicateur(s) en alerte. Voir le détail ci-dessous.", icon="🔴")
else:
    st.info("Aucune mesure disponible pour l'instant : le pipeline n'a encore produit aucun bilan.", icon="⚪")
for r in rouges + oranges:
    st.markdown(f"- {g.ICONE_ETAT[r.etat]} **{r.libelle}** : {g.nombre(r.valeur)} {r.unite} ({texte_seuils(r)})")

# =============================================================================
# 2. Les 4 chiffres clés
# =============================================================================
def chiffre_cle(colonne, cle: str, titre: str, aide: str) -> None:
    r = next(x for x in resultats if x.cle == cle)
    delta, couleur_delta = None, "off"
    if precedent is not None and cle in historique and r.valeur is not None and pd.notna(precedent.get(cle)):
        ecart = round(r.valeur - precedent[cle], 1)
        if ecart != 0:          # valeur stable : pas de flèche (elle laisserait croire à une hausse)
            delta = f"{'+' if ecart > 0 else ''}{g.nombre(ecart)} {r.unite} vs run précédent"
            couleur_delta = "normal" if r.sens == "min" else "inverse"   # vert = mieux, rouge = moins bien
    colonne.metric(f"{g.ICONE_ETAT[r.etat]} {titre}", f"{g.nombre(r.valeur)} {r.unite}", delta,
                   delta_color=couleur_delta, help=aide, border=True)


st.subheader("L'essentiel")
c1, c2, c3, c4 = st.columns(4)
chiffre_cle(c1, "taux_entrees_valides", "Données valides",
            "Part des données collectées qui arrivent jusqu'au jeu de données final, après nettoyage.")
chiffre_cle(c2, "fraicheur_h", "Âge des données",
            "Temps écoulé depuis le dernier chargement réussi. Le pipeline tourne une fois par jour.")
chiffre_cle(c3, "taux_succes_runs", "Runs réussis (7 j)",
            "Part des exécutions du pipeline terminées sans erreur sur les 7 derniers jours.")
chiffre_cle(c4, "cout_estime_mois_eur", "Coût mensuel estimé",
            "Estimation de ce que coûterait le pipeline sur un serveur cloud (hypothèses dans l'onglet Coût).")

base = donnees.get("base")
if base:
    b1, b2, b3 = st.columns(3)
    b1.metric("Publications en base", g.nombre(base["compteurs"]["publications"]), border=True)
    b2.metric("Exemples prêts pour l'entraînement", g.nombre(base["compteurs"]["exemples_entrainement"]),
              help="Texte + image valide + label vrai/faux : ce que le data scientist peut utiliser.", border=True)
    b3.metric("Articles récents à analyser", g.nombre(base["compteurs"]["articles_inference"]),
              help="Articles RSS sans verdict, sur lesquels le détecteur sera appliqué.", border=True)


# =============================================================================
# 3. Un onglet par famille de KPI
# =============================================================================
def cartes(famille: str) -> None:
    """Une carte par KPI : valeur, état (icône + mot), question en langage courant, seuils."""
    liste = [r for r in resultats if r.famille == famille]
    for debut in range(0, len(liste), 3):
        colonnes = st.columns(3)
        for colonne, r in zip(colonnes, liste[debut:debut + 3]):
            with colonne.container(border=True):
                st.markdown(f"**{r.libelle}**")
                st.markdown(f"<span style='font-size:1.9rem;font-weight:600'>{g.nombre(r.valeur)}</span> {r.unite}",
                            unsafe_allow_html=True)
                st.markdown(f"{g.ICONE_ETAT[r.etat]} {g.LIBELLE_ETAT[r.etat]}")
                st.caption(f"{r.question}  \n{texte_seuils(r)}")


def evolution(cles: list[str]) -> None:
    """Courbe d'évolution de chaque KPI au fil des runs réussis (2 par ligne)."""
    if historique.empty:
        st.info("Pas encore d'historique de runs réussis.")
        return
    libelles = [libelle_run(r, d).replace(" (", "<br>(") for r, d in zip(historique["run_id"], historique["date"])]
    colonnes = st.columns(2)
    for i, cle in enumerate(cles):
        serie = [None if pd.isna(v) else float(v) for v in historique[cle]]
        if all(v is None for v in serie):
            colonnes[i % 2].info(f"{config['kpi'][cle]['libelle']} : mesuré à partir des runs instrumentés (étape 6).")
            continue
        colonnes[i % 2].plotly_chart(g.courbe_kpi(libelles, serie, config["kpi"][cle]),
                                     width="stretch", key=f"courbe_{cle}")


def ressources_dernier_run() -> pd.DataFrame:
    """Ressources de chaque tâche du dernier run instrumenté (bilan de l'étape 6)."""
    for bilan in reversed(donnees["bilans"]):
        if bilan["statut"] == "succes" and bilan.get("ressources"):
            lignes = [{"Tâche": NOMS_TACHES.get(t, t), **r} for t, r in bilan["ressources"].items() if r]
            return pd.DataFrame(lignes).rename(columns={
                "duree_s": "Durée (s)", "cpu_s": "CPU (s)", "memoire_max_mo": "Mémoire max (Mo)",
                "requetes_http": "Requêtes HTTP", "mo_telecharges": "Téléchargé (Mo)",
                "timeout_s": "Limite de temps (s)"}).assign(run=bilan["run_id"])
    return pd.DataFrame()


onglets = st.tabs([*FAMILLES.values(), "📋 Historique et alertes"])

# --- Précision
with onglets[0]:
    st.markdown("Les données produites sont-elles **justes et utilisables** pour entraîner le détecteur ?")
    cartes("precision")
    dernier = next((b for b in reversed(donnees["bilans"]) if b["statut"] == "succes"), None)
    gauche, droite = st.columns(2)
    if dernier:
        verif = dernier.get("verification", {})
        etapes = {"Lignes collectées": dernier.get("lignes_brutes") or dernier["transformation"].get("lecture"),
                  "Après nettoyage": dernier["transformation"].get("colonnes"),
                  "Chargées en base": verif.get("publications_en_base"),
                  "Prêtes pour l'entraînement": verif.get("entrainement_multimodal")}
        etapes = {k: v for k, v in etapes.items() if v is not None}
        gauche.plotly_chart(g.entonnoir(list(etapes), list(etapes.values())), width="stretch")
        gauche.caption("Chaque barre montre ce qui reste après une étape. Les pertes viennent surtout des titres "
                       "inexploitables, des doublons et des images invalides : elles sont voulues.")
    if base and base["par_source"]:
        par_source = pd.DataFrame(base["par_source"]).groupby("source")["publications"].sum()
        noms = {"fakeddit": "Fakeddit (Reddit)", "factcheck": "Fact Check (Google)", "rss": "Flux RSS (presse)"}
        droite.plotly_chart(g.barres([noms.get(s, s) for s in par_source.index], par_source.tolist(),
                                     "D'où viennent les publications en base ?", "publications"),
                            width="stretch")
        droite.caption("Fakeddit fournit la majorité des exemples : un déséquilibre à surveiller pour le modèle.")
    st.markdown("##### Évolution d'un run à l'autre")
    evolution(["taux_entrees_valides", "taux_images_valides", "part_entrainement_multimodal", "part_label_faux"])

# --- Rapidité
with onglets[1]:
    st.markdown("Le pipeline **tient-il ses délais** et fonctionne-t-il de manière **fiable** ?")
    cartes("rapidite")
    if not runs.empty:
        r_tries = runs.sort_values("date")
        libelles = [libelle_run(r, d) for r, d in zip(r_tries["run_id"], r_tries["date"])]
        d = config["kpi"]["duree_run_min"]
        st.plotly_chart(g.barres_runs(libelles, r_tries["duree_min"].tolist(), r_tries["statut"].tolist(),
                                      d["attention"], d["alerte"]), width="stretch")
        st.caption("Chaque barre est une exécution du pipeline. Rouge = échec : les données de ce jour-là n'ont pas "
                   "été chargées (la base garde la version précédente, qui reste juste).")
    taches = donnees.get("taches_airflow")
    if taches:
        df_t = pd.DataFrame(taches)
        df_t = df_t[(df_t["etat"] == "success") & df_t["duree_s"].notna()]
        moyennes = df_t.groupby("tache")["duree_s"].mean()
        st.plotly_chart(g.barres([NOMS_TACHES.get(t, t) for t in moyennes.index], moyennes.round(1).tolist(),
                                 "Quelles étapes prennent le plus de temps ? (durée moyenne)", "s"),
                        width="stretch")
        st.caption("La collecte Fakeddit et le téléchargement des images dominent : ils attendent des sites "
                   "externes, avec une pause volontaire entre deux requêtes pour ne pas les surcharger.")

# --- Coût
with onglets[2]:
    st.markdown("Quelles **ressources** le pipeline consomme-t-il, et combien coûterait-il ?")
    cartes("cout")
    ressources = ressources_dernier_run()
    if not ressources.empty:
        gauche, droite = st.columns(2)
        visibles = ressources[ressources["Durée (s)"] >= 1]   # tâches d'au moins 1 s (le reste : tableau)
        gauche.plotly_chart(g.barres_duree_cpu(visibles["Tâche"].tolist(), visibles["Durée (s)"].tolist(),
                                               visibles["CPU (s)"].tolist()), width="stretch")
        gauche.caption("Quand la barre bleue est bien plus longue que l'orange, la tâche attend le réseau : "
                       "un serveur plus puissant ne la rendrait pas plus rapide.")
        droite.plotly_chart(g.barres(ressources["Tâche"].tolist(), ressources["Mémoire max (Mo)"].tolist(),
                                     "Quelle mémoire chaque tâche utilise-t-elle ?", "Mo"),
                            width="stretch")
        with st.expander("Voir les ressources de chaque tâche (dernier run instrumenté)"):
            st.dataframe(ressources.drop(columns="run"), hide_index=True, width="stretch")
    stockage = dict(donnees["stockage_go"])
    if base:
        stockage["Base PostgreSQL"] = round(base["compteurs"]["taille_base_octets"] / 1024 ** 3, 3)
    noms_stockage = {"data/images": "Images", "data/raw": "Données brutes", "data/processed": "Jeu de données final"}
    gauche, droite = st.columns(2)
    gauche.plotly_chart(g.barres([noms_stockage.get(k, k) for k in stockage], list(stockage.values()),
                                 "Où est occupé l'espace disque ?", "Go", decimales=2), width="stretch")
    gauche.caption("Les images représentent l'essentiel de l'espace : c'est ce poste qui grandira avec le temps.")
    with droite:
        st.markdown("##### Hypothèses du coût estimé")
        h = config["cout"]
        st.markdown(f"""
| Poste | Tarif retenu |
|---|---|
| Calcul | {g.nombre(h['eur_par_heure_cpu'], 3)} € par heure de processeur |
| Mémoire | {g.nombre(h['eur_par_go_ram_heure'], 3)} € par Go et par heure |
| Stockage | {g.nombre(h['eur_par_go_stockage_mois'], 2)} € par Go et par mois |
| Fréquence | {h['runs_par_mois']} runs par mois |
""")
        st.caption("Ordres de grandeur de tarifs cloud « à l'usage » : l'estimation sert à comparer les runs et à "
                   "anticiper la croissance, ce n'est pas une facture. Une machine allumée en permanence coûterait "
                   "davantage.")
    st.markdown("##### Évolution d'un run à l'autre")
    evolution(["cpu_run_min", "memoire_max_mo", "requetes_http_run", "volume_telecharge_mo"])

# --- Historique et alertes
with onglets[3]:
    st.markdown("##### Journal des alertes")
    alertes = list(reversed(lit_alertes(RACINE / config["chemins"]["alertes"])))
    if alertes:
        st.dataframe(pd.DataFrame([{
            "Date": heure_locale(datetime.fromisoformat(a["date"]), True),
            "Niveau": f"{g.ICONE_ETAT.get(a['niveau'], '')} {g.LIBELLE_ETAT.get('alerte' if a['niveau'] == 'alerte' else 'attention')}",
            "Type": TYPES_ALERTE.get(a["type"], a["type"]),
            "Étape": NOMS_TACHES.get(a.get("tache"), a.get("tache") or "—"),
            "Message": a["message"], "Run": a.get("run_id")} for a in alertes[:100]]),
            hide_index=True, width="stretch")
    else:
        st.success("Aucune alerte enregistrée.", icon="🟢")

    st.markdown("##### Historique des runs")
    if not runs.empty:
        etats_runs = {"succes": "🟢 Réussi", "echec": "🔴 Échec", "en_cours": "⚪ En cours"}
        st.dataframe(runs.sort_values("date", ascending=False).assign(
            Début=lambda df: df["date"].map(lambda d: heure_locale(d, True)),
            Résultat=lambda df: df["statut"].map(etats_runs),
            Durée=lambda df: df["duree_min"].map(lambda v: f"{g.nombre(v)} min" if pd.notna(v) else "—"),
        )[["Début", "Résultat", "Durée", "run_id"]].rename(columns={"run_id": "Identifiant du run"}),
            hide_index=True, width="stretch")

    with st.expander("Voir les KPI de chaque run (tableau complet)"):
        if not historique.empty:
            libelles_kpi = {k: f"{d['libelle']} ({d['unite']})" for k, d in config["kpi"].items()}
            st.dataframe(historique.assign(date=historique["date"].map(lambda d: heure_locale(d, True)))
                         .rename(columns=libelles_kpi), hide_index=True, width="stretch")
