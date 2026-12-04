"""Point d'entrée du pipeline de TRANSFORMATION CheckIt.AI.

Exemples :
    python run_transformation.py                     # transformation (images : liens + statuts)
    python run_transformation.py --download-images   # + téléchargement, empreinte, images partagées

Étapes (chacune journalisée) :
    LECTURE      data/raw/*/*.jsonl -> contrôle du schéma -> aplatissement de `extra`
    TRAITEMENT   nettoyage -> normalisation -> labels -> images -> colonnes -> contrôles qualité
    EXPORT       data/processed/publications.parquet + .csv

Sorties :
    data/processed/publications.parquet / .csv  : jeu de données transformé
    logs/transform_runs/transform_<horodatage>.json : rapport (étapes, suppressions, empreintes)
    logs/extraction_<date>.log                     : journal détaillé

Reproductible : les données brutes ne sont jamais modifiées ; toutes les règles sont dans
config/transform.yaml et config/label_mapping.yaml ; le rapport contient l'empreinte des entrées.

Codes de sortie :
    0 = jeu de données exporté
    1 = contrôle qualité bloquant en échec (rien n'est exporté)
    2 = erreur de configuration ou d'entrée (rien n'est exporté)
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from app.helpers.config import DEFAULT_CONFIG_PATH, ConfigError, PROJECT_ROOT, load_config, project_path
from app.helpers.http_client import build_http_client
from app.helpers.logger import get_logger, setup_logging
from app.transform.checks import ErreurQualite, applique_controles
from app.transform.cleaning import applique_nettoyage
from app.transform.exporter import chemin_lisible, empreinte_fichiers, exporte, selectionne_colonnes
from app.transform.features import genere_colonnes
from app.transform.images import applique_images
from app.transform.journal import JournalTransformation
from app.transform.labels import charge_regles, applique_labels
from app.transform.reader import aplatit_extra, lit_donnees_brutes, verifie_schema

EXIT_OK, EXIT_QUALITE, EXIT_CONFIG = 0, 1, 2
TRANSFORM_CONFIG_PATH = PROJECT_ROOT / "config" / "transform.yaml"


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transformation des données extraites en jeu de données exploitable.")
    parser.add_argument("--config", default=str(TRANSFORM_CONFIG_PATH), help="configuration de la transformation")
    parser.add_argument("--download-images", action="store_true",
                        help="télécharger les images valides (empreinte SHA-256, détection des images partagées)")
    parser.add_argument("--log-level", default="INFO", help="niveau de log (DEBUG, INFO, WARNING…)")
    return parser.parse_args(argv)


def ecrit_rapport(rapport: dict, dossier: Path) -> Path:
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"transform_{datetime.now():%Y-%m-%d_%H-%M-%S}.json"
    chemin.write_text(json.dumps(rapport, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return chemin


def main(argv=None) -> int:
    args = parse_args(argv)
    debut = time.monotonic()
    rapport = {"debut": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
               "options": {"download_images": args.download_images}}
    journal = JournalTransformation()

    # ------------------------------------------------------------------ configuration
    try:
        config = load_config(args.config)
        config_extraction = load_config(DEFAULT_CONFIG_PATH)       # User-Agent, délais (téléchargement d'images)
        setup_logging(args.log_level, project_path(config_extraction["paths"]["log_dir"]))
        chemins = {k: project_path(v) for k, v in config["paths"].items()}
        regles = charge_regles(chemins["label_mapping"])
    except (ConfigError, KeyError, ValueError, OSError) as exc:
        print(f"Erreur de configuration : {exc}", file=sys.stderr)
        return EXIT_CONFIG

    logger = get_logger("run_transformation")
    logger.info("=== Début de la transformation | téléchargement des images : %s",
                "oui" if args.download_images else "non")
    code = EXIT_OK
    try:
        # ============================================================== 1. LECTURE
        journal.demarre_etape()
        df, stats_lecture = lit_donnees_brutes(chemins["raw_dir"])
        journal.enregistre("lecture", len(df), len(df), {"ligne_json_corrompue": stats_lecture["lignes_corrompues"]},
                           {"fichiers": stats_lecture["fichiers_lus"]})

        journal.demarre_etape()
        avant = len(df)
        df, rejets = verifie_schema(df, config["reading"]["required_fields"])
        journal.enregistre("controle_schema", avant, len(df), rejets)

        journal.demarre_etape()
        df = aplatit_extra(df)
        journal.enregistre("aplatissement_extra", len(df), len(df), details={"colonnes": df.shape[1]})

        # ============================================================== 2. TRAITEMENT
        df = applique_nettoyage(df, config, journal)
        df = applique_labels(df, regles, journal)
        http = build_http_client(config_extraction["general"]) if args.download_images else None
        df = applique_images(df, config, journal, http=http, images_dir=chemins["images_dir"],
                             telecharger=args.download_images)
        df = genere_colonnes(df, config, journal)
        applique_controles(df, set(regles.classes), journal, racine_projet=PROJECT_ROOT)

        # ============================================================== 3. EXPORT
        journal.demarre_etape()
        df = selectionne_colonnes(df, config["drop_columns"])
        fichiers = exporte(df, chemins["processed_dir"], config["export"]["base_name"],
                           config["export"]["formats"], config["export"]["csv_separator"])
        journal.enregistre("export", len(df), len(df), details={
            "fichiers": [chemin_lisible(f, PROJECT_ROOT) for f in fichiers], "colonnes": df.shape[1]})

        rapport["resultat"] = {
            "publications": len(df),
            "colonnes": list(df.columns),
            "usage": df["usage"].value_counts().to_dict(),
            "entrainement_multimodal": int((df["est_multimodale"] & (df["usage"] == "entrainement")).sum()),
            "label_binaire": df["label_binaire"].value_counts().to_dict(),
        }
        rapport["statut"] = "succes"

    except ErreurQualite as exc:
        logger.error("Export annulé : %s", exc)
        rapport["statut"], rapport["erreur"], code = "echec_qualite", str(exc), EXIT_QUALITE
    except (FileNotFoundError, ValueError) as exc:
        logger.error("Données d'entrée invalides : %s", exc)
        rapport["statut"], rapport["erreur"], code = "echec_entree", str(exc), EXIT_CONFIG

    # Le rapport est écrit dans TOUS les cas (succès ou échec) : traçabilité
    rapport["duree_s"] = round(time.monotonic() - debut, 1)
    rapport["etapes"] = journal.to_dict()
    entrees = sorted(chemins["raw_dir"].glob("*/*.jsonl")) + [Path(args.config).resolve(), chemins["label_mapping"]]
    rapport["empreintes_entrees"] = empreinte_fichiers([f for f in entrees if f.exists()], PROJECT_ROOT)
    chemin_rapport = ecrit_rapport(rapport, chemins["reports_dir"])

    logger.info("=== Fin de la transformation : %s en %.1fs | rapport : %s",
                rapport["statut"], rapport["duree_s"], chemin_lisible(chemin_rapport, PROJECT_ROOT))
    return code


if __name__ == "__main__":
    sys.exit(main())
