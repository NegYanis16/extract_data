"""Configuration des logs : affichage console + fichier journalier dans logs/.

Usage :
    setup_logging(level="INFO", log_dir=Path("logs"))   # une seule fois, au démarrage
    logger = get_logger(__name__)                       # dans chaque module
    logger.info("message")
"""

import logging
from datetime import datetime
from pathlib import Path

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)-28s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logging(level: str = "INFO", log_dir: Path | None = None) -> Path | None:
    """Configure le logger racine. Renvoie le chemin du fichier de log (ou None)."""
    root = logging.getLogger()
    root.setLevel(level.upper())
    root.handlers.clear()  # évite les doublons si la fonction est appelée deux fois

    formatter = logging.Formatter(LOG_FORMAT, DATE_FORMAT)

    # 1) Console : pour suivre l'exécution en direct
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    root.addHandler(console)

    # 2) Fichier : une trace conservée par jour (utile quand le script tourne sans surveillance)
    log_file = None
    if log_dir is not None:
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / f"extraction_{datetime.now():%Y-%m-%d}.log"
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)

    # Les bibliothèques tierces sont très bavardes : on ne garde que leurs avertissements.
    # (urllib3 en DEBUG afficherait aussi les URL complètes, donc la clé API.)
    for noisy in ("urllib3", "PIL", "charset_normalizer"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    return log_file


def get_logger(name: str) -> logging.Logger:
    """Renvoie un logger nommé (le nom du module apparaît dans chaque ligne de log)."""
    return logging.getLogger(name)
