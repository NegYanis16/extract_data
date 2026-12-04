"""Étape 5 du pipeline : GÉNÉRATION DE COLONNES utiles au modèle et à l'analyse.

| Colonne               | Rôle                                                                 |
|-----------------------|----------------------------------------------------------------------|
| texte_modele          | entrée NLP (titre + texte, SANS fuite du verdict pour Fact Check)    |
| nb_mots_titre         | longueur du titre (filtrage, analyse)                                |
| nb_caracteres_titre   | idem                                                                 |
| part_majuscules_titre | % de lettres en majuscules (indice de sensationnalisme)              |
| titre_court           | titre de 2 mots ou moins (l'information est surtout dans l'image)    |
| annee_publication     | repérer les biais temporels (Fakeddit 2011-2019, Fact Check récent)  |
| ratio_image           | largeur / hauteur de l'image                                         |
| est_multimodale       | titre exploitable ET image valide propre à la publication            |
| label_binaire_num     | cible numérique : 1 = faux (classe à détecter), 0 = vrai             |
| fiabilite_label       | élevée (fact-checker) / moyenne (supervision distante)               |
"""

import pandas as pd

from app.transform.journal import JournalTransformation

FIABILITE_PAR_ORIGINE = {"fact_checker": "elevee", "distant_supervision": "moyenne"}


def construit_texte_modele(titre, texte, inclure_texte: bool) -> str | None:
    """Assemble le texte donné au modèle NLP."""
    morceaux = [titre]
    if inclure_texte and isinstance(texte, str) and texte:
        morceaux.append(texte)
    morceaux = [m for m in morceaux if isinstance(m, str) and m]
    return " ".join(morceaux) or None


def part_majuscules(texte) -> float | None:
    """Pourcentage de lettres en majuscules ("BREAKING NEWS !" -> 100.0)."""
    if not isinstance(texte, str):
        return None
    lettres = [c for c in texte if c.isalpha()]
    if not lettres:
        return None
    return round(sum(c.isupper() for c in lettres) / len(lettres) * 100, 1)


def genere_colonnes(df: pd.DataFrame, config: dict, journal: JournalTransformation) -> pd.DataFrame:
    """Ajoute les colonnes dérivées et journalise leur résumé."""
    journal.demarre_etape()
    df = df.copy()
    regles = config["features"]
    sources_sans_texte = set(regles["model_text_exclude_text_for_sources"])

    # --- Texte pour le modèle NLP
    df["texte_modele"] = [
        construit_texte_modele(titre, texte, inclure_texte=source not in sources_sans_texte)
        for titre, texte, source in zip(df["titre"], df["texte"], df["source"])
    ]
    df["texte_modele"] = df["texte_modele"].astype("string")

    # --- Caractéristiques du titre
    df["nb_mots_titre"] = df["titre"].str.split().str.len().astype("Int64")
    df["nb_caracteres_titre"] = df["titre"].str.len().astype("Int64")
    df["part_majuscules_titre"] = df["titre"].map(part_majuscules).astype("Float64")
    df["titre_court"] = df["nb_mots_titre"] <= config["cleaning"]["short_title_max_words"]

    # --- Date
    df["annee_publication"] = df["date_publication"].dt.year.astype("Int64")

    # --- Image
    df["ratio_image"] = (df["image_largeur"] / df["image_hauteur"]).round(2).astype("Float64")
    df.loc[~df["image_valide"], "ratio_image"] = pd.NA

    # --- Association texte-image : la publication est-elle exploitable en multimodal ?
    df["est_multimodale"] = df["image_valide"] & df["titre"].notna()

    # --- Labels prêts pour l'entraînement
    df["label_binaire_num"] = df["label_binaire"].map(
        lambda l: pd.NA if pd.isna(l) else int(l == regles["positive_label"])).astype("Int64")
    df["fiabilite_label"] = df["origine_label"].map(FIABILITE_PAR_ORIGINE).astype("string")

    entrainement_multimodal = df["est_multimodale"] & (df["usage"] == "entrainement")
    journal.enregistre("generation_colonnes", len(df), len(df), details={
        "colonnes_ajoutees": ["texte_modele", "nb_mots_titre", "nb_caracteres_titre", "part_majuscules_titre",
                              "titre_court", "annee_publication", "ratio_image", "est_multimodale",
                              "label_binaire_num", "fiabilite_label"],
        "publications_multimodales": int(df["est_multimodale"].sum()),
        "entrainement_multimodal": int(entrainement_multimodal.sum()),
        "equilibre_entrainement_multimodal_pct": df.loc[entrainement_multimodal, "label_binaire"]
            .value_counts(normalize=True).mul(100).round(1).to_dict(),
        "titres_courts": int(df["titre_court"].sum()),
    })
    return df
