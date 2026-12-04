"""Collecte des données du monitoring : fichiers de bilan, API REST d'Airflow, base PostgreSQL.

Trois sources complémentaires :
  source                 ce qu'elle apporte                                  disponible si
  logs/etl_runs/*.json   volumes, qualité, ressources de chaque run          toujours (fichiers locaux)
  API Airflow (Viewer)   état et durée de TOUS les runs et tâches,           Airflow démarré
                         y compris les échecs et les nouvelles tentatives
  PostgreSQL             état actuel de la base (volumes, fraîcheur, taille)  conteneur démarré

Chaque source est lue indépendamment : si l'une est indisponible, son erreur est renvoyée
(le tableau de bord l'affiche) et les autres sont quand même utilisées.
Accès en LECTURE SEULE uniquement : compte Airflow de rôle Viewer, rôle PostgreSQL monitoring_reader.
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests

from app.helpers.config import PROJECT_ROOT, load_config
from app.helpers.logger import get_logger

logger = get_logger(__name__)

CHEMIN_CONFIG = PROJECT_ROOT / "config" / "monitoring.yaml"
STATUTS_AIRFLOW = {"success": "succes", "failed": "echec"}   # tout autre état : run en cours


def charge_config(chemin: Path = CHEMIN_CONFIG) -> dict:
    return load_config(chemin)


def _date(texte: str | None) -> datetime | None:
    """Date ISO -> datetime avec fuseau (les bilans locaux sans fuseau sont en UTC dans le conteneur)."""
    if not texte:
        return None
    date = datetime.fromisoformat(texte.replace("Z", "+00:00"))
    return date if date.tzinfo else date.replace(tzinfo=timezone.utc)


# =============================================================================
# 1. Fichiers de bilan
# =============================================================================
def lit_bilans(dossier: Path, racine: Path = PROJECT_ROOT) -> list[dict]:
    """Bilans des runs (etl_*.json = réussi, echec_*.json = tâche en échec), du plus ancien au plus récent.

    Les bilans antérieurs à l'étape 6 n'ont ni « statut » ni répartition des labels : le statut
    vaut « succes » (seul un run réussi écrivait un bilan) et les labels sont relus dans le rapport
    de transformation référencé par le bilan.
    """
    bilans = []
    for fichier in sorted(dossier.glob("*.json")):
        try:
            bilan = json.loads(fichier.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            logger.warning("Bilan illisible ignoré : %s (%s)", fichier.name, exc)
            continue
        bilan.setdefault("statut", "succes")
        bilan["date"] = _date(bilan.get("debut") or bilan.get("date"))
        bilan["fichier"] = fichier.name
        rapport = bilan.get("export", {}).get("rapport")
        if bilan["statut"] == "succes" and "label_binaire" not in bilan.get("export", {}) and rapport:
            try:
                bilan["label_binaire"] = json.loads((racine / rapport).read_text(encoding="utf-8"))["label_binaire"]
            except (OSError, KeyError, json.JSONDecodeError):
                pass                                   # KPI « part de faux » inconnu pour ce run
        bilans.append(bilan)
    return sorted(bilans, key=lambda b: b["date"] or datetime.min.replace(tzinfo=timezone.utc))


def taille_dossiers_go(racine: Path, dossiers: list[str]) -> dict[str, float]:
    """Espace disque occupé par chaque dossier de données, en Go."""
    tailles = {}
    for dossier in dossiers:
        chemin = racine / dossier
        octets = sum(f.stat().st_size for f in chemin.rglob("*") if f.is_file()) if chemin.exists() else 0
        tailles[dossier] = round(octets / 1024 ** 3, 3)
    return tailles


# =============================================================================
# 2. API REST d'Airflow (compte Viewer)
# =============================================================================
DUREE_RUN_MIN_S = 60   # l'extraction seule dure plusieurs minutes : un run plus court n'est pas réel


def _duree_run_min(duree_s: float | None) -> float | None:
    """Durée d'un run en minutes, ou None si elle n'a pas de sens.

    Quand on relance seulement quelques tâches d'un run (« Clear »), Airflow remet sa date de début
    à l'heure de la relance : la durée affichée (ex. 0,0 min) ne mesure plus le run complet.
    """
    if not duree_s or duree_s < DUREE_RUN_MIN_S:
        return None
    return round(duree_s / 60, 1)


class ClientAirflow:
    """Lecture de l'historique des runs par l'API REST v2 d'Airflow 3 (authentification par jeton JWT)."""

    def __init__(self, url: str, utilisateur: str, mot_de_passe: str, timeout: float = 10):
        self.url = url.rstrip("/")
        self.timeout = timeout
        reponse = requests.post(f"{self.url}/auth/token", timeout=timeout,
                                json={"username": utilisateur, "password": mot_de_passe})
        reponse.raise_for_status()
        self.entetes = {"Authorization": f"Bearer {reponse.json()['access_token']}"}

    def _pages(self, chemin: str, cle: str, params: dict, maximum: int) -> list[dict]:
        """Lit une liste paginée (l'API renvoie au plus 100 éléments par appel)."""
        elements, offset = [], 0
        while len(elements) < maximum:
            page = requests.get(f"{self.url}{chemin}", headers=self.entetes, timeout=self.timeout,
                                params={**params, "limit": 100, "offset": offset})
            page.raise_for_status()
            lot = page.json()[cle]
            elements += lot
            if len(lot) < 100:
                break
            offset += 100
        return elements[:maximum]

    def runs(self, dag_id: str, maximum: int = 100) -> list[dict]:
        bruts = self._pages(f"/api/v2/dags/{dag_id}/dagRuns", "dag_runs", {"order_by": "-run_after"}, maximum)
        return [{"run_id": r["dag_run_id"], "type": r["run_type"],
                 "statut": STATUTS_AIRFLOW.get(r["state"], "en_cours"), "etat_airflow": r["state"],
                 "date": _date(r["start_date"]), "fin": _date(r["end_date"]),
                 "duree_min": _duree_run_min(r.get("duration"))} for r in bruts]

    def taches(self, dag_id: str, maximum: int = 5000) -> list[dict]:
        """Toutes les instances de tâches de tous les runs (« ~ » = tous les runs)."""
        bruts = self._pages(f"/api/v2/dags/{quote(dag_id)}/dagRuns/~/taskInstances", "task_instances",
                            {"order_by": "-start_date"}, maximum)
        return [{"run_id": t["dag_run_id"], "tache": t["task_id"], "etat": t["state"],
                 "duree_s": t["duration"], "tentative": t["try_number"],
                 "date": _date(t["start_date"])} for t in bruts]


# =============================================================================
# 3. Base PostgreSQL (rôle monitoring_reader)
# =============================================================================
def lit_base(config_base: dict, mot_de_passe: str) -> dict:
    """Compteurs globaux, volumes par source et historique des chargements (vues kpi_*)."""
    import psycopg2                       # import local : inutile si la base n'est pas consultée
    import psycopg2.extras

    conn = psycopg2.connect(host=config_base["hote"], port=config_base["port"], dbname=config_base["nom"],
                            user=config_base["utilisateur"], password=mot_de_passe, connect_timeout=5,
                            application_name="tableau_de_bord_kpi")
    try:
        conn.set_session(readonly=True)   # double sécurité : la session ne peut rien écrire
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM kpi_base")
            compteurs = dict(cur.fetchone())
            cur.execute("SELECT * FROM kpi_publications_par_source")
            par_source = [dict(l) for l in cur.fetchall()]
            cur.execute("SELECT run_id, debut, fin, statut, nb_lignes_lues, nb_inserees, nb_mises_a_jour "
                        "FROM chargement ORDER BY debut")
            chargements = [dict(l) for l in cur.fetchall()]
    finally:
        conn.close()
    return {"compteurs": compteurs, "par_source": par_source, "chargements": chargements}


# =============================================================================
# Collecte complète (utilisée par le tableau de bord)
# =============================================================================
def collecte_tout(config: dict, racine: Path = PROJECT_ROOT, env: dict | None = None) -> dict:
    """Lit les 3 sources. Une source en erreur est signalée dans « erreurs » sans bloquer les autres."""
    env = os.environ if env is None else env
    chemins = config["chemins"]
    donnees = {"bilans": lit_bilans(racine / chemins["bilans_etl"], racine),
               "stockage_go": taille_dossiers_go(racine, chemins["stockage"]),
               "runs_airflow": None, "taches_airflow": None, "base": None, "erreurs": {}}

    try:
        client = ClientAirflow(config["airflow"]["url"], env["AIRFLOW_MONITORING_USER"],
                               env["AIRFLOW_MONITORING_PASSWORD"])
        donnees["runs_airflow"] = client.runs(config["airflow"]["dag_id"], config["airflow"]["nb_runs_max"])
        donnees["taches_airflow"] = client.taches(config["airflow"]["dag_id"])
    except KeyError as exc:
        donnees["erreurs"]["airflow"] = f"identifiant absent du .env : {exc}"
    except requests.RequestException as exc:
        donnees["erreurs"]["airflow"] = f"Airflow injoignable ({type(exc).__name__})"

    try:
        donnees["base"] = lit_base(config["base"], env["CHECKIT_MONITORING_PASSWORD"])
    except KeyError as exc:
        donnees["erreurs"]["base"] = f"mot de passe absent du .env : {exc}"
    except Exception as exc:              # psycopg2.Error, module absent… : jamais bloquant
        donnees["erreurs"]["base"] = f"base injoignable ({type(exc).__name__})"
    return donnees
