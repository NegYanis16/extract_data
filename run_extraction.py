"""Point d'entrée unique du pipeline d'extraction CheckIt.AI.

Exemples :
    python run_extraction.py                          # toutes les sources activées dans config.yaml
    python run_extraction.py --sources rss,factcheck  # seulement certaines sources
    python run_extraction.py --limit 50               # exécution courte (50 éléments max par source)
    python run_extraction.py --no-image-check         # sans validation des images (plus rapide)

Le script s'exécute sans aucune intervention : tous les paramètres viennent de config.yaml,
.env et des options ci-dessus. Il produit :
- data/raw/<source>/<date>.jsonl : les publications extraites ;
- logs/extraction_<date>.log     : le journal d'exécution ;
- logs/runs/run_<horodatage>.json : le bilan chiffré de l'exécution (servira aux KPI).

Codes de sortie (lus par un ordonnanceur comme Airflow ou cron) :
    0 = toutes les sources ont réussi
    1 = au moins une source a échoué (les autres ont quand même été extraites)
    2 = erreur de configuration (rien n'a été extrait)
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone

from app.extractors import EXTRACTORS
from app.helpers.config import ConfigError, DEFAULT_CONFIG_PATH, load_config, project_path
from app.helpers.http_client import build_http_client
from app.helpers.logger import get_logger, setup_logging

EXIT_OK, EXIT_SOURCE_FAILED, EXIT_CONFIG_ERROR = 0, 1, 2


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Extraction de publications multimodales (texte + image).")
    parser.add_argument("--sources", help=f"sources à extraire, séparées par des virgules ({', '.join(EXTRACTORS)}). "
                                          "Par défaut : toutes celles activées dans la config.")
    parser.add_argument("--limit", type=int, help="nombre maximal d'éléments traités par source")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="chemin du fichier de configuration")
    parser.add_argument("--log-level", help="niveau de log (DEBUG, INFO, WARNING…) ; écrase la config")
    parser.add_argument("--no-image-check", action="store_true", help="ne pas valider les liens d'images")
    return parser.parse_args(argv)


def select_sources(config: dict, requested: str | None) -> list[str]:
    """Liste des sources à exécuter : celles demandées, sinon celles activées dans la config."""
    if requested:
        names = [name.strip() for name in requested.split(",") if name.strip()]
        unknown = [name for name in names if name not in EXTRACTORS]
        if unknown:
            raise ConfigError(f"Source(s) inconnue(s) : {', '.join(unknown)}. "
                              f"Disponibles : {', '.join(EXTRACTORS)}")
        return names
    return [name for name, cfg in config["sources"].items()
            if cfg.get("enabled", True) and name in EXTRACTORS]


def save_run_report(report: dict, log_dir) -> str:
    runs_dir = log_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    path = runs_dir / f"run_{datetime.now():%Y-%m-%d_%H-%M-%S}.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return str(path)


def main(argv=None) -> int:
    args = parse_args(argv)

    # --- 1. Configuration : en cas d'erreur, on s'arrête avant toute extraction
    try:
        config = load_config(args.config)
        log_dir = project_path(config["paths"]["log_dir"])
        setup_logging(args.log_level or config["logging"]["level"], log_dir)
        sources = select_sources(config, args.sources)
    except (ConfigError, KeyError) as exc:
        print(f"Erreur de configuration : {exc}", file=sys.stderr)
        return EXIT_CONFIG_ERROR

    logger = get_logger("run_extraction")
    general = dict(config["general"])
    if args.no_image_check:
        general["check_images"] = False
    raw_dir = project_path(config["paths"]["raw_dir"])
    http = build_http_client(general)

    started_at = datetime.now(timezone.utc)
    start = time.monotonic()
    logger.info("=== Début de l'extraction | sources : %s | limite : %s",
                ", ".join(sources) or "aucune", args.limit or "config")

    # --- 2. Extraction source par source : l'échec de l'une n'empêche pas les autres
    results = []
    for name in sources:
        try:
            extractor = EXTRACTORS[name](config["sources"][name], general, http, raw_dir,
                                         max_items=args.limit)
        except Exception as exc:
            # Ex. clé API absente du .env : la source est en échec, on passe à la suivante
            logger.error("[%s] impossible de démarrer : %s", name, exc)
            results.append({"source": name, "failed": True, "error": str(exc)})
            continue
        stats = extractor.run()
        results.append({
            "source": stats.source, "failed": stats.failed, "fetched": stats.fetched,
            "written": stats.written, "already_known": stats.already_known,
            "invalid": stats.invalid, "errors": stats.errors,
            "image_status": dict(stats.image_status), "duration_s": round(stats.duration_s, 1),
        })
    http.close()

    # --- 3. Bilan global
    failed = [r["source"] for r in results if r["failed"]]
    report = {
        "started_at": started_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "duration_s": round(time.monotonic() - start, 1),
        "sources": results,
        "total_written": sum(r.get("written", 0) for r in results),
        "status": "failed" if failed else "success",
        "options": {"sources": sources, "limit": args.limit, "check_images": general.get("check_images", True)},
    }
    report_path = save_run_report(report, log_dir)

    logger.info("=== Bilan : %d nouvelles publications en %.1fs | sources en échec : %s",
                report["total_written"], report["duration_s"], ", ".join(failed) or "aucune")
    logger.info("Bilan détaillé : %s", report_path)
    return EXIT_SOURCE_FAILED if failed else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
