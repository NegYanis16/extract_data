"""Calcul des KPI du pipeline et comparaison aux seuils de config/monitoring.yaml.

Ce module ne lit RIEN (ni fichier, ni réseau, ni base) : il reçoit des données déjà collectées
(app/monitoring/collecte.py) et renvoie des nombres. Il est donc entièrement testable, et
utilisé à l'identique par le tableau de bord ET par le DAG (alertes de fin de run).

Trois familles, comme demandé :
- précision : les données produites sont-elles justes et utilisables ?
- rapidité  : le pipeline tient-il ses délais ?
- coût      : quelles ressources consomme-t-il ?
"""

from dataclasses import dataclass
from datetime import datetime, timedelta

OK, ATTENTION, ALERTE, INCONNU = "ok", "attention", "alerte", "inconnu"
GRAVITE = {INCONNU: 0, OK: 1, ATTENTION: 2, ALERTE: 3}     # pour trouver le pire état
STATUT_IMAGE_SANS_IMAGE = "url_absente"                     # publication sans image : pas un échec


@dataclass
class ResultatKpi:
    cle: str
    libelle: str
    famille: str
    unite: str
    question: str
    sens: str
    attention: float
    alerte: float
    valeur: float | None
    etat: str


# =============================================================================
# Comparaison aux seuils
# =============================================================================
def evalue(valeur: float | None, definition: dict) -> str:
    """État d'un KPI : ok, attention, alerte (seuil strictement dépassé), ou inconnu (pas de mesure)."""
    if valeur is None:
        return INCONNU
    if definition["sens"] == "min":
        franchi = lambda seuil: valeur < seuil
    elif definition["sens"] == "max":
        franchi = lambda seuil: valeur > seuil
    else:
        raise ValueError(f"Sens inconnu : {definition['sens']} (attendu : min ou max)")
    if franchi(definition["alerte"]):
        return ALERTE
    if franchi(definition["attention"]):
        return ATTENTION
    return OK


def evalue_tous(valeurs: dict, config: dict) -> list[ResultatKpi]:
    """Évalue tous les KPI déclarés dans la configuration (valeur absente -> état « inconnu »)."""
    resultats = []
    for cle, d in config["kpi"].items():
        valeur = valeurs.get(cle)
        resultats.append(ResultatKpi(cle=cle, libelle=d["libelle"], famille=d["famille"], unite=d["unite"],
                                     question=d["question"], sens=d["sens"], attention=d["attention"],
                                     alerte=d["alerte"], valeur=valeur, etat=evalue(valeur, d)))
    return resultats


def etat_global(resultats: list[ResultatKpi]) -> str:
    """Le pire état parmi les KPI mesurés : c'est la couleur du bandeau du tableau de bord."""
    etats = [r.etat for r in resultats if r.etat != INCONNU]
    return max(etats, key=GRAVITE.get) if etats else INCONNU


# =============================================================================
# KPI mesurés par UN run réussi (bilan logs/etl_runs/etl_*.json)
# =============================================================================
def _pourcentage(numerateur, denominateur) -> float | None:
    if not denominateur or numerateur is None:
        return None
    return round(100 * numerateur / denominateur, 1)


def kpi_du_run(bilan: dict) -> dict:
    """KPI de précision, de rapidité et de coût calculables à partir du bilan d'un run réussi.

    Les bilans antérieurs à l'étape 6 n'ont ni ressources ni durée : ces KPI valent alors None.
    """
    verification = bilan.get("verification", {})
    controles = bilan.get("controles_qualite", {})
    ressources = [r for r in (bilan.get("ressources") or {}).values() if r]

    # Entrées valides : publications finales / lignes brutes lues (avant tout rejet).
    # Anciens bilans : lignes après le contrôle de schéma (aucun rejet de schéma constaté).
    lignes_brutes = bilan.get("lignes_brutes") or bilan.get("transformation", {}).get("lecture")
    publications = bilan.get("export", {}).get("publications")

    # Images : statuts de TOUTES les sources extraites (seulement les nouvelles publications)
    statuts: dict[str, int] = {}
    for source in bilan.get("extraction", []):
        for statut, nombre in (source.get("statuts_images") or {}).items():
            statuts[statut] = statuts.get(statut, 0) + nombre
    statuts.pop(STATUT_IMAGE_SANS_IMAGE, None)

    # Avertissements : dict {contrôle: lignes} depuis l'étape 6, sinon déduits du nombre de réussis
    avertissements = controles.get("avertissements")
    nb_avertissements = (len(avertissements) if avertissements is not None
                         else controles.get("total", 0) - controles.get("reussis", 0))

    # Répartition vrai / faux : dans l'export depuis l'étape 6, sinon ajoutée par la collecte
    labels = bilan.get("export", {}).get("label_binaire") or bilan.get("label_binaire") or {}

    def somme(cle):
        return sum(r[cle] for r in ressources if r.get(cle) is not None) if ressources else None

    memoires = [r["memoire_max_mo"] for r in ressources if r.get("memoire_max_mo") is not None]
    parts_timeout = [100 * r["duree_s"] / r["timeout_s"] for r in ressources if r.get("timeout_s")]
    cpu = somme("cpu_s")

    return {
        # --- précision
        "taux_entrees_valides": _pourcentage(publications, lignes_brutes),
        "taux_images_valides": _pourcentage(statuts.get("ok", 0), sum(statuts.values())),
        # Un run réussi a forcément passé les contrôles bloquants (sinon le DAG s'arrête)
        "controles_bloquants_en_echec": 0 if controles else None,
        "controles_avertissements": nb_avertissements if controles else None,
        "violations_regles_base": (sum(verification["violations_regles"].values())
                                   if "violations_regles" in verification else None),
        "publications_manquantes": verification.get("publications_manquantes"),
        "auteurs_non_chiffres": verification.get("auteurs_non_chiffres"),
        "part_entrainement_multimodal": _pourcentage(verification.get("entrainement_multimodal"),
                                                     verification.get("publications_en_base")),
        "part_label_faux": _pourcentage(labels.get("faux"), sum(labels.values())) if labels else None,
        # --- rapidité
        "duree_run_min": round(bilan["duree_run_s"] / 60, 1) if bilan.get("duree_run_s") else None,
        "part_timeout_tache": round(max(parts_timeout), 1) if parts_timeout else None,
        # --- coût
        "cpu_run_min": round(cpu / 60, 2) if cpu is not None else None,
        "memoire_max_mo": max(memoires) if memoires else None,
        "requetes_http_run": somme("requetes_http"),
        "volume_telecharge_mo": round(somme("mo_telecharges"), 1) if ressources else None,
    }


# =============================================================================
# KPI calculés sur l'HISTORIQUE des runs
# =============================================================================
def fraicheur_h(dernier_succes: datetime | None, maintenant: datetime) -> float | None:
    """Âge, en heures, des dernières données chargées avec succès."""
    if dernier_succes is None:
        return None
    return round((maintenant - dernier_succes).total_seconds() / 3600, 1)


def taux_succes(runs: list[dict], maintenant: datetime, fenetre_jours: int) -> float | None:
    """% de runs réussis parmi les runs TERMINÉS de la fenêtre (les runs en cours sont ignorés).

    runs : [{"statut": "succes" | "echec" | "en_cours", "date": datetime}, ...]
    """
    debut = maintenant - timedelta(days=fenetre_jours)
    termines = [r for r in runs if r["statut"] in ("succes", "echec") and r["date"] and r["date"] >= debut]
    if not termines:
        return None
    return _pourcentage(sum(r["statut"] == "succes" for r in termines), len(termines))


def nouvelles_tentatives(numeros_tentative: list[int]) -> int | None:
    """Nombre de nouvelles tentatives d'un run : une tâche passée à la tentative 3 en a fait 2."""
    if not numeros_tentative:
        return None
    return sum(max(n - 1, 0) for n in numeros_tentative)


# =============================================================================
# Synthèse : valeur ACTUELLE de chaque KPI à partir des données collectées
# =============================================================================
def historique_runs(donnees: dict) -> list[dict]:
    """Liste des runs : celle d'Airflow si disponible (contient aussi les échecs), sinon les bilans."""
    if donnees.get("runs_airflow") is not None:
        return donnees["runs_airflow"]
    # Sans Airflow : 1 run = 1 run_id. Plusieurs bilans peuvent porter le même run_id (2 tâches en
    # échec, ou un échec puis une relance réussie) : le run est réussi si l'un de ses bilans l'est.
    runs: dict[str, dict] = {}
    for b in donnees.get("bilans", []):
        run = runs.setdefault(b["run_id"], {"run_id": b["run_id"], "statut": "echec", "date": b["date"],
                                            "duree_min": None})
        if b["statut"] == "succes":
            run["statut"] = "succes"
            run["duree_min"] = round(b["duree_run_s"] / 60, 1) if b.get("duree_run_s") else None
        if b["date"] and (run["date"] is None or b["date"] < run["date"]):
            run["date"] = b["date"]
    return list(runs.values())


def historique_kpi(donnees: dict) -> list[dict]:
    """KPI de chaque run RÉUSSI (pour les courbes d'évolution), du plus ancien au plus récent.

    La durée vient du bilan, ou à défaut d'Airflow (bilans antérieurs à l'étape 6).
    """
    durees_airflow = {r["run_id"]: r.get("duree_min") for r in donnees.get("runs_airflow") or []}
    lignes = []
    for bilan in donnees.get("bilans", []):
        if bilan["statut"] != "succes":
            continue
        valeurs = kpi_du_run(bilan)
        if valeurs["duree_run_min"] is None:
            valeurs["duree_run_min"] = durees_airflow.get(bilan["run_id"])
        lignes.append({"run_id": bilan["run_id"], "date": bilan["date"], **valeurs})
    return lignes


def valeurs_courantes(donnees: dict, config: dict, maintenant: datetime) -> dict:
    """Valeur actuelle de chaque KPI : dernier run réussi + historique + base + disque."""
    historique = historique_kpi(donnees)
    valeurs = dict(historique[-1]) if historique else {}
    valeurs.pop("run_id", None)
    valeurs.pop("date", None)

    runs = historique_runs(donnees)
    base = donnees.get("base")

    # Fraîcheur : la base fait foi (dernier chargement réussi), sinon le dernier run réussi
    if base and base["compteurs"].get("dernier_chargement_reussi"):
        dernier_succes = base["compteurs"]["dernier_chargement_reussi"]
    else:
        succes = [r.get("fin") or r["date"] for r in runs if r["statut"] == "succes" and r.get("date")]
        dernier_succes = max(succes) if succes else None
    valeurs["fraicheur_h"] = fraicheur_h(dernier_succes, maintenant)
    valeurs["taux_succes_runs"] = taux_succes(runs, maintenant, config["fenetre_jours"])
    if base:
        valeurs["violations_regles_base"] = base["compteurs"]["violations_regles"]   # état ACTUEL de la base

    # Nouvelles tentatives du dernier run TERMINÉ (seule l'API Airflow connaît les tentatives)
    termines = [r for r in runs if r["statut"] in ("succes", "echec") and r.get("date")]
    if donnees.get("taches_airflow") is not None and termines:
        dernier = max(termines, key=lambda r: r["date"])["run_id"]
        valeurs["nouvelles_tentatives"] = nouvelles_tentatives(
            [t["tentative"] for t in donnees["taches_airflow"] if t["run_id"] == dernier and t["tentative"]])

    # Stockage : fichiers de données + taille de la base
    stockage = sum(donnees.get("stockage_go", {}).values())
    if base:
        stockage += base["compteurs"]["taille_base_octets"] / 1024 ** 3
    valeurs["stockage_total_go"] = round(stockage, 2)
    valeurs["cout_estime_mois_eur"] = cout_mensuel_eur(valeurs, valeurs["stockage_total_go"], config["cout"])
    return valeurs


# =============================================================================
# Coût estimé (équivalent cloud)
# =============================================================================
def cout_mensuel_eur(valeurs_run: dict, stockage_go: float | None, hypotheses: dict) -> float | None:
    """Estimation du coût mensuel : calcul des runs + mémoire réservée pendant les runs + stockage.

    - calcul  : heures CPU d'un run x prix d'une heure de vCPU ;
    - mémoire : pic de mémoire x durée du run (majorant : on réserve le pic pendant tout le run) ;
    - stockage: Go occupés x prix du Go par mois.
    C'est un coût « à l'usage » (serverless / machine allumée seulement pendant le run) :
    une machine allumée en permanence coûterait plus cher (voir le plan de monitoring).
    """
    cpu_min, memoire_mo, duree_min = (valeurs_run.get(k) for k in ("cpu_run_min", "memoire_max_mo", "duree_run_min"))
    if cpu_min is None or memoire_mo is None or duree_min is None or stockage_go is None:
        return None
    par_run = (cpu_min / 60 * hypotheses["eur_par_heure_cpu"]
               + memoire_mo / 1024 * duree_min / 60 * hypotheses["eur_par_go_ram_heure"])
    total = par_run * hypotheses["runs_par_mois"] + stockage_go * hypotheses["eur_par_go_stockage_mois"]
    return round(total, 2)
