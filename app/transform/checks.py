"""Étape 6 du pipeline : CONTRÔLES QUALITÉ avant l'export.

Chaque contrôle vérifie une règle que le jeu de données final DOIT respecter.
- contrôle BLOQUANT en échec -> le pipeline s'arrête SANS exporter :
  mieux vaut aucun fichier qu'un fichier faux utilisé pour entraîner un modèle ;
- contrôle d'AVERTISSEMENT en échec -> signalé dans le journal, l'export continue.

Tous les résultats (réussis ou non) sont journalisés : c'est la preuve de qualité du jeu de données.
"""

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from app.transform.journal import JournalTransformation

USAGES = {"entrainement", "inference", "exclu"}
LANGUES = {"fr", "en"}


class ErreurQualite(Exception):
    """Au moins un contrôle bloquant a échoué."""


@dataclass
class Controle:
    nom: str
    bloquant: bool
    lignes_en_echec: int

    @property
    def reussi(self) -> bool:
        return self.lignes_en_echec == 0


def execute_controles(df: pd.DataFrame, classes_autorisees: set[str],
                      racine_projet: Path | None = None) -> list[Controle]:
    """Exécute tous les contrôles et renvoie leur résultat (sans lever d'exception)."""
    label = df["label_binaire"]
    controles = [
        # --- Intégrité
        Controle("identifiants_uniques", True, int(df["id"].duplicated().sum())),
        # Miroir de la contrainte UNIQUE (url) de la base : détecter le problème ICI plutôt qu'au chargement
        Controle("urls_uniques", True, int((df["url"].notna() & df["url"].duplicated()).sum())),
        Controle("titre_present", True, int(df["titre"].isna().sum())),
        Controle("source_presente", True, int(df["source"].isna().sum())),
        # --- Labels
        Controle("label_binaire_autorise", True, int((label.notna() & ~label.isin(["vrai", "faux"])).sum())),
        Controle("classe_fine_autorisee", True,
                 int((df["classe_fine"].notna() & ~df["classe_fine"].isin(classes_autorisees)).sum())),
        Controle("usage_autorise", True, int((~df["usage"].isin(USAGES)).sum())),
        Controle("usage_coherent_avec_label", True,
                 int(((df["usage"] == "entrainement") != label.notna()).sum())),
        Controle("label_numerique_coherent", True,
                 int((label.notna() != df["label_binaire_num"].notna()).sum())),
        Controle("rss_sans_label", True, int(((df["source"] == "rss") & label.notna()).sum())),
        # --- Association texte-image
        Controle("multimodale_a_une_image_valide", True,
                 int((df["est_multimodale"] & (~df["image_valide"] | df["image_url"].isna())).sum())),
        # --- Avertissements (n'empêchent pas l'export)
        Controle("langue_attendue", False, int((~df["langue"].isin(LANGUES)).sum())),
        Controle("date_publication_presente", False, int(df["date_publication"].isna().sum())),
        Controle("date_publication_pas_dans_le_futur", False,
                 int((df["date_publication"] > pd.Timestamp.now(tz="UTC") + pd.Timedelta(days=1)).sum())),
    ]

    # Si les images ont été téléchargées : chaque fichier référencé doit exister
    if "image_chemin" in df.columns and racine_projet is not None:
        chemins = df.loc[df["est_multimodale"] & df["image_chemin"].notna(), "image_chemin"]
        absents = sum(not (racine_projet / c).exists() for c in chemins)
        controles.append(Controle("fichiers_images_existent", True, absents))

    return controles


def applique_controles(df: pd.DataFrame, classes_autorisees: set[str], journal: JournalTransformation,
                       racine_projet: Path | None = None) -> list[Controle]:
    """Exécute les contrôles, les journalise, et lève ErreurQualite si un contrôle bloquant échoue."""
    journal.demarre_etape()
    controles = execute_controles(df, classes_autorisees, racine_projet)
    journal.enregistre("controles_qualite", len(df), len(df), details={
        "reussis": [c.nom for c in controles if c.reussi],
        "echecs_bloquants": {c.nom: c.lignes_en_echec for c in controles if not c.reussi and c.bloquant},
        "avertissements": {c.nom: c.lignes_en_echec for c in controles if not c.reussi and not c.bloquant},
    })
    echecs = [c for c in controles if c.bloquant and not c.reussi]
    if echecs:
        raise ErreurQualite("Contrôles bloquants en échec : "
                            + ", ".join(f"{c.nom} ({c.lignes_en_echec} lignes)" for c in echecs))
    return controles
