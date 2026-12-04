"""Chargement de la configuration (config.yaml) et des secrets (.env).

Deux sources de paramètres, volontairement séparées :
- config/config.yaml : paramètres non sensibles, versionnés dans Git ;
- .env               : secrets (clé API), jamais versionnés.
"""

import os
from pathlib import Path

import yaml
from dotenv import load_dotenv

# Racine du projet : ce fichier est dans app/helpers/, on remonte de 2 niveaux
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


class ConfigError(Exception):
    """Erreur de configuration (fichier absent, clé manquante…)."""


def load_config(path: Path | str = DEFAULT_CONFIG_PATH) -> dict:
    """Lit le fichier YAML et charge le fichier .env dans les variables d'environnement."""
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"Fichier de configuration introuvable : {path}")

    with path.open(encoding="utf-8") as f:
        config = yaml.safe_load(f)  # safe_load : n'exécute aucun code contenu dans le YAML

    load_dotenv(PROJECT_ROOT / ".env")
    return config


def get_secret(name: str) -> str:
    """Renvoie la valeur d'une variable d'environnement, ou lève une erreur claire si absente."""
    value = os.getenv(name)
    if not value:
        raise ConfigError(
            f"Variable '{name}' absente : la renseigner dans le fichier .env "
            f"(voir .env.example)."
        )
    return value


def project_path(relative: str) -> Path:
    """Convertit un chemin relatif de la config en chemin absolu depuis la racine du projet."""
    return PROJECT_ROOT / relative
