"""Étape 3 du pipeline : MAPPING DES LABELS.

Produit, pour chaque publication, trois colonnes :
    verdict_original (déjà présent, jamais modifié) -> classe_fine -> label_binaire
et une colonne `usage` : à quoi la publication peut servir pour l'IA.

    label_binaire = "vrai" / "faux" -> LA CIBLE DU MODÈLE (vide = exclue de l'entraînement)
    usage         = "entrainement"  -> a un label binaire
                    "inference"     -> source sans label (RSS) : pour tester le modèle sur l'actualité
                    "exclu"         -> verdict incertain ou non reconnu

Toutes les règles viennent de config/label_mapping.yaml (aucune règle écrite dans le code).
"""

import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import yaml

from app.transform.cleaning import normalise_pour_comparaison
from app.transform.journal import JournalTransformation


@dataclass
class ReglesLabels:
    """Règles de mapping chargées et prêtes à l'emploi (expressions régulières compilées)."""
    classes: dict                                   # classe fine -> {"binaire": ..., "description": ...}
    regles_factcheck: list[tuple[str, list[re.Pattern]]]
    classe_par_defaut: str
    champ_fakeddit: str
    mapping_fakeddit: dict

    def binaire(self, classe_fine: str | None) -> str | None:
        """Traduit une classe fine en label binaire ("vrai", "faux" ou None)."""
        # pandas représente une valeur absente par None ou NaN selon les cas : on gère les deux
        if classe_fine is None or pd.isna(classe_fine):
            return None
        return self.classes[classe_fine]["binaire"]


def charge_regles(chemin: Path) -> ReglesLabels:
    """Lit label_mapping.yaml, compile les motifs et vérifie la cohérence du fichier."""
    with Path(chemin).open(encoding="utf-8") as f:
        config = yaml.safe_load(f)

    classes = config["classes"]
    regles = [(regle["classe"], [re.compile(motif) for motif in regle["motifs"]])
              for regle in config["factcheck"]["rules"]]

    # Une faute de frappe dans le YAML doit être détectée tout de suite, pas en fin de pipeline
    utilisees = ({c for c, _ in regles} | set(config["fakeddit"]["mapping"].values())
                 | {config["factcheck"]["default_class"]})
    inconnues = utilisees - set(classes)
    if inconnues:
        raise ValueError(f"Classes utilisées mais non déclarées dans 'classes' : {sorted(inconnues)}")

    return ReglesLabels(
        classes=classes,
        regles_factcheck=regles,
        classe_par_defaut=config["factcheck"]["default_class"],
        champ_fakeddit=config["fakeddit"]["field"],
        mapping_fakeddit=config["fakeddit"]["mapping"],
    )


def classe_verdict(verdict, regles: ReglesLabels) -> str:
    """Classe un verdict de fact-checker : la PREMIÈRE règle qui correspond l'emporte.

    Ex. "Faux. Il s'agit d'un montage." -> "contenu_manipule" (règle testée avant "faux").
    """
    texte = normalise_pour_comparaison(verdict)
    for classe, motifs in regles.regles_factcheck:
        if any(motif.search(texte) for motif in motifs):
            return classe
    return regles.classe_par_defaut


def mappe_label(ligne: pd.Series, regles: ReglesLabels) -> str | None:
    """Renvoie la classe fine d'une publication, selon sa source."""
    if ligne["source"] == "factcheck":
        return classe_verdict(ligne["verdict_original"], regles)
    if ligne["source"] == "fakeddit":
        return regles.mapping_fakeddit.get(ligne.get(regles.champ_fakeddit), regles.classe_par_defaut)
    return None   # RSS : pas de label (un label ne se déduit pas de la réputation d'un média)


def determine_usage(source: str, label_binaire: str | None) -> str:
    if label_binaire is not None:
        return "entrainement"
    if source == "rss":
        return "inference"
    return "exclu"


def applique_labels(df: pd.DataFrame, regles: ReglesLabels, journal: JournalTransformation) -> pd.DataFrame:
    """Ajoute classe_fine, label_binaire et usage, et journalise la répartition obtenue."""
    journal.demarre_etape()
    df = df.copy()
    df["classe_fine"] = df.apply(mappe_label, axis=1, regles=regles)
    df["label_binaire"] = df["classe_fine"].map(regles.binaire)
    # .map() transforme None en NaN : on normalise en valeurs manquantes pandas
    df["label_binaire"] = df["label_binaire"].astype("string")
    df["classe_fine"] = df["classe_fine"].astype("string")
    df["usage"] = [determine_usage(s, None if pd.isna(l) else l)
                   for s, l in zip(df["source"], df["label_binaire"])]

    # Verdicts non reconnus : listés pour enrichir les règles de label_mapping.yaml
    non_reconnus = df.loc[df["classe_fine"] == regles.classe_par_defaut, "verdict_original"]
    exemples = [v[:80] for v, _ in Counter(non_reconnus.dropna()).most_common(5)]

    factcheck = df[df["source"] == "factcheck"]
    couverture = (factcheck["classe_fine"] != regles.classe_par_defaut).mean() * 100 if len(factcheck) else 0

    journal.enregistre("mapping_labels", len(df), len(df), details={
        "classe_fine_par_source": {s: g["classe_fine"].value_counts().to_dict()
                                   for s, g in df.groupby("source") if g["classe_fine"].notna().any()},
        "label_binaire": df["label_binaire"].value_counts().to_dict(),
        "usage": df["usage"].value_counts().to_dict(),
        "couverture_regles_factcheck_pct": round(couverture, 1),
        "verdicts_non_reconnus": int(len(non_reconnus)),
        "exemples_non_reconnus": exemples,
    })
    return df
