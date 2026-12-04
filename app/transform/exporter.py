"""Étape 7 du pipeline : EXPORT du jeu de données transformé.

- selectionne_colonnes() : retire les colonnes inutiles et range les autres dans un ordre lisible ;
- exporte()              : écrit Parquet (référence) et CSV (consultation), de façon atomique ;
- empreinte_fichiers()   : empreinte des entrées (données brutes + configuration) pour la traçabilité.
"""

import hashlib
from pathlib import Path

import pandas as pd

# Ordre des colonnes dans le fichier final : du plus important au plus technique.
# Les colonnes non listées (propres à une source) sont placées à la fin.
ORDRE_COLONNES = [
    # identification
    "id", "source", "editeur", "type_source", "url", "domaine",
    # contenu textuel
    "titre", "texte", "texte_modele", "langue", "auteur",
    # image
    "image_url", "image_valide", "motif_image_invalide", "image_chemin", "image_empreinte",
    "image_format", "image_largeur", "image_hauteur", "ratio_image", "nb_publications_image", "statut_image",
    # labels et usage
    "label_binaire", "label_binaire_num", "classe_fine", "verdict_original", "origine_label",
    "fiabilite_label", "usage", "est_multimodale",
    # caractéristiques dérivées
    "nb_mots_titre", "nb_caracteres_titre", "part_majuscules_titre", "titre_court",
    # dates
    "date_publication", "annee_publication", "date_collecte",
]


def selectionne_colonnes(df: pd.DataFrame, colonnes_a_supprimer: list[str]) -> pd.DataFrame:
    df = df.drop(columns=[c for c in colonnes_a_supprimer if c in df.columns])
    premieres = [c for c in ORDRE_COLONNES if c in df.columns]
    autres = sorted(c for c in df.columns if c not in premieres)
    return df[premieres + autres]


def _ecrit_atomiquement(chemin: Path, ecrire) -> None:
    """Écrit dans un fichier temporaire puis le renomme.

    Si le pipeline est interrompu pendant l'écriture, l'ancien fichier reste intact :
    on n'obtient jamais un fichier à moitié écrit.
    """
    temporaire = chemin.with_suffix(chemin.suffix + ".tmp")
    ecrire(temporaire)
    temporaire.replace(chemin)


def exporte(df: pd.DataFrame, dossier: Path, nom: str, formats: list[str], separateur_csv: str = ";") -> list[Path]:
    """Exporte le tableau dans les formats demandés. Renvoie la liste des fichiers écrits."""
    dossier.mkdir(parents=True, exist_ok=True)
    fichiers = []
    for fmt in formats:
        chemin = dossier / f"{nom}.{fmt}"
        if fmt == "parquet":
            # Parquet conserve les types (dates, entiers, booléens) et compresse les données
            _ecrit_atomiquement(chemin, lambda p: df.to_parquet(p, index=False))
        elif fmt == "csv":
            # utf-8-sig : Excel reconnaît l'UTF-8 et affiche correctement les accents
            _ecrit_atomiquement(chemin, lambda p: df.to_csv(p, index=False, sep=separateur_csv,
                                                             encoding="utf-8-sig", date_format="%Y-%m-%dT%H:%M:%SZ"))
        else:
            raise ValueError(f"Format d'export inconnu : {fmt}")
        fichiers.append(chemin)
    return fichiers


def chemin_lisible(chemin: Path, racine: Path) -> str:
    """Chemin relatif à la racine du projet si possible, sinon absolu ; toujours avec des "/".

    (Les données ou la configuration peuvent se trouver hors du projet, ex. disque partagé.)
    """
    chemin = Path(chemin).resolve()
    try:
        return chemin.relative_to(racine.resolve()).as_posix()
    except ValueError:
        return chemin.as_posix()


def empreinte_fichiers(fichiers: list[Path], racine: Path) -> dict[str, str]:
    """Empreinte SHA-256 (12 premiers caractères) de chaque fichier d'entrée.

    Inscrite dans le rapport : deux exécutions avec les mêmes empreintes d'entrée
    doivent produire le même résultat (reproductibilité vérifiable).
    Clé = chemin relatif complet : les fichiers bruts de sources différentes portent
    le même nom (ex. "2026-11-13.jsonl"), le nom seul ne suffit pas.
    """
    return {chemin_lisible(f, racine): hashlib.sha256(f.read_bytes()).hexdigest()[:12] for f in fichiers}
