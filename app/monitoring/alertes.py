"""Journal des alertes du pipeline : logs/alertes/alertes.jsonl (1 alerte = 1 ligne JSON).

Pourquoi un fichier JSON Lines ?
- ajout en fin de fichier : deux écritures ne s'écrasent jamais, l'historique est conservé ;
- lisible par un humain (1 ligne = 1 événement) ET par le tableau de bord (pandas.read_json) ;
- aucun service externe à configurer.

Qui écrit ici ?
- les callbacks du DAG : tâche en échec définitif (niveau « alerte »), nouvelle tentative (« attention ») ;
- l'évaluation des KPI en fin de run : seuil dépassé (phase 3).
"""

import json
from datetime import datetime, timezone
from pathlib import Path

NIVEAUX = ("attention", "alerte")
NOM_FICHIER = "alertes.jsonl"
LONGUEUR_MAX_MESSAGE = 500        # un message d'erreur complet (pile d'appels) reste dans les logs Airflow


def ecrit_alerte(dossier: Path, niveau: str, type_alerte: str, message: str,
                 run_id: str | None = None, tache: str | None = None, details: dict | None = None) -> dict:
    """Ajoute une alerte au journal et la renvoie."""
    if niveau not in NIVEAUX:
        raise ValueError(f"Niveau d'alerte inconnu : {niveau} (attendu : {', '.join(NIVEAUX)})")
    alerte = {
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "niveau": niveau,
        "type": type_alerte,                  # echec_tache, nouvelle_tentative, seuil_kpi
        "run_id": run_id,
        "tache": tache,
        "message": message[:LONGUEUR_MAX_MESSAGE],
        "details": details or {},
    }
    dossier.mkdir(parents=True, exist_ok=True)
    with (dossier / NOM_FICHIER).open("a", encoding="utf-8") as f:
        f.write(json.dumps(alerte, ensure_ascii=False, default=str) + "\n")
    return alerte


def alerte_seuils(dossier: Path, resultats: list, run_id: str | None = None,
                  delai_rappel_h: float | None = None, maintenant: datetime | None = None) -> list[dict]:
    """Écrit une alerte pour chaque KPI au niveau « alerte » (rouge). Renvoie les alertes écrites.

    resultats      : liste de ResultatKpi (app/monitoring/kpi.py)
    delai_rappel_h : pour une vérification PÉRIODIQUE (toutes les heures), une alerte déjà écrite
                     pour ce KPI depuis moins de N heures n'est pas réécrite : sinon une donnée
                     périmée produirait 24 alertes identiques par jour et on finirait par les ignorer.
    """
    maintenant = maintenant or datetime.now(timezone.utc)
    recentes = set()
    if delai_rappel_h is not None:
        for alerte in lit_alertes(dossier):
            date = datetime.fromisoformat(alerte["date"])
            if alerte.get("type") == "seuil_kpi" and (maintenant - date).total_seconds() < delai_rappel_h * 3600:
                recentes.add(alerte.get("details", {}).get("kpi"))

    ecrites = []
    for r in resultats:
        if r.etat != "alerte" or r.cle in recentes:
            continue
        comparaison = "inférieur" if r.sens == "min" else "supérieur"
        message = f"{r.libelle} : {r.valeur} {r.unite} ({comparaison} au seuil d'alerte {r.alerte} {r.unite})"
        ecrites.append(ecrit_alerte(dossier, "alerte", "seuil_kpi", message, run_id=run_id,
                                    details={"kpi": r.cle, "valeur": r.valeur, "seuil": r.alerte}))
    return ecrites


def lit_alertes(dossier: Path) -> list[dict]:
    """Toutes les alertes, de la plus ancienne à la plus récente (ligne illisible ignorée)."""
    fichier = dossier / NOM_FICHIER
    if not fichier.exists():
        return []
    alertes = []
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        try:
            alertes.append(json.loads(ligne))
        except json.JSONDecodeError:
            continue                       # une ligne corrompue ne doit pas masquer les autres
    return alertes
