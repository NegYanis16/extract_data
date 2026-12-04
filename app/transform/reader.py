"""Étape 1 du pipeline : LECTURE des données brutes.

1. lit_donnees_brutes() : charge tous les fichiers data/raw/<source>/*.jsonl dans un seul tableau ;
2. verifie_schema()     : écarte les lignes qui ne respectent pas le contrat Publication ;
3. aplatit_extra()      : transforme le dictionnaire `extra` (propre à chaque source) en colonnes.

Les fichiers bruts ne sont JAMAIS modifiés : le pipeline peut être rejoué à l'identique.
"""

import json
from pathlib import Path

import pandas as pd

from app.helpers.logger import get_logger

logger = get_logger("transform.lecture")


def lit_donnees_brutes(raw_dir: Path) -> tuple[pd.DataFrame, dict]:
    """Lit tous les JSONL de raw_dir/<source>/ et renvoie (tableau, statistiques de lecture).

    Lecture ligne par ligne (plutôt que pd.read_json) : une ligne corrompue est
    ignorée et signalée, au lieu de faire échouer la lecture de tout le fichier.
    """
    fichiers = sorted(raw_dir.glob("*/*.jsonl"))
    if not fichiers:
        raise FileNotFoundError(f"Aucun fichier JSONL dans {raw_dir} : lancer d'abord run_extraction.py")

    lignes, corrompues = [], 0
    for fichier in fichiers:
        with fichier.open(encoding="utf-8") as f:
            for numero, ligne in enumerate(f, start=1):
                if not ligne.strip():
                    continue
                try:
                    lignes.append(json.loads(ligne))
                except json.JSONDecodeError:
                    corrompues += 1
                    logger.warning("Ligne JSON illisible ignorée : %s:%d", fichier.name, numero)

    stats = {"fichiers": len(fichiers), "lignes_corrompues": corrompues,
             "fichiers_lus": [f.relative_to(raw_dir).as_posix() for f in fichiers]}
    return pd.DataFrame(lignes), stats


def verifie_schema(df: pd.DataFrame, champs_obligatoires: list[str]) -> tuple[pd.DataFrame, dict]:
    """Garde les lignes dont tous les champs obligatoires sont présents et non vides.

    Renvoie (lignes valides, {raison: nombre de lignes rejetées}).
    """
    colonnes_absentes = [c for c in champs_obligatoires if c not in df.columns]
    if colonnes_absentes:
        # Le format d'entrée a changé : erreur bloquante, inutile de continuer
        raise ValueError(f"Colonnes obligatoires absentes des données brutes : {colonnes_absentes}")

    rejets = {}
    masque_valide = pd.Series(True, index=df.index)
    for champ in champs_obligatoires:
        vide = df[champ].isna() | df[champ].astype(str).str.strip().eq("")
        nouveaux_rejets = vide & masque_valide
        rejets[f"{champ}_manquant"] = int(nouveaux_rejets.sum())
        masque_valide &= ~vide

    # Un identifiant doit être unique (garanti par l'extraction : on le vérifie quand même)
    doublons_id = df["id"].duplicated() & masque_valide
    rejets["id_en_double"] = int(doublons_id.sum())
    masque_valide &= ~doublons_id

    return df[masque_valide].reset_index(drop=True), rejets


def aplatit_extra(df: pd.DataFrame) -> pd.DataFrame:
    """Transforme la colonne `extra` (dictionnaire) en colonnes séparées.

    Ex. extra = {"subreddit": "pics", "score": 12} -> colonnes "subreddit" et "score".
    Les clés absentes pour une source donnent des valeurs vides (NaN) pour ses lignes.
    Si une clé porte le même nom qu'une colonne existante, elle est préfixée par "extra_".
    """
    if "extra" not in df.columns:
        return df
    extra = pd.json_normalize(df["extra"].map(lambda e: e if isinstance(e, dict) else {}).tolist())
    extra.index = df.index
    extra.columns = [f"extra_{c}" if c in df.columns else c for c in extra.columns]
    return pd.concat([df.drop(columns="extra"), extra], axis=1)
