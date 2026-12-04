"""Étape 2 du pipeline : NETTOYAGE et NORMALISATION.

Fonctions élémentaires (testables une à une) :
    nettoie_texte()                 -> texte propre (Unicode, espaces, apostrophes)
    normalise_pour_comparaison()    -> clé de comparaison (minuscules, sans accents)
    supprime_titres_inexploitables()-> titres vides et titres "bouche-trou"
    normalise_dates()               -> vraies dates UTC + repli sur la date de l'affirmation
    normalise_sources()             -> famille de source, éditeur, langue
    dedoublonne_par_titre()         -> même affirmation vérifiée plusieurs fois
    renomme_colonnes()              -> noms explicites

applique_nettoyage() enchaîne ces fonctions et journalise chaque transformation.
"""

import re
import unicodedata

import pandas as pd

from app.transform.journal import JournalTransformation

# Caractères invisibles ou exotiques fréquents dans les textes web
_ESPACES_SPECIAUX = re.compile(r"[     \t\r\n]+")   # insécables, fines, tabulations
_CARACTERES_INVISIBLES = re.compile(r"[​‌‍⁠﻿]")    # largeur nulle, BOM
_APOSTROPHES = re.compile(r"[’‘`´ʼ]")
_ESPACES_MULTIPLES = re.compile(r" {2,}")

# Colonnes de texte nettoyées.
# label_raw n'y figure PAS : le verdict d'origine est conservé à l'identique (traçabilité) ;
# le mapping des labels applique sa propre normalisation.
COLONNES_TEXTE = ["title", "text", "author", "claimant"]


# =============================================================================
# Fonctions élémentaires
# =============================================================================
def nettoie_texte(texte) -> str | None:
    """Rend un texte homogène SANS en changer le sens.

    - Unicode NFC : un "é" écrit avec 2 caractères (e + accent) devient 1 seul caractère ;
    - espaces insécables / fines / tabulations / retours à la ligne -> espace simple ;
    - caractères invisibles supprimés ;
    - apostrophes typographiques (’) -> apostrophe simple (') ;
    - espaces en trop supprimés. Texte vide -> None.
    """
    if texte is None or (isinstance(texte, float) and pd.isna(texte)):
        return None
    texte = unicodedata.normalize("NFC", str(texte))
    texte = _CARACTERES_INVISIBLES.sub("", texte)
    texte = _ESPACES_SPECIAUX.sub(" ", texte)
    texte = _APOSTROPHES.sub("'", texte)
    texte = _ESPACES_MULTIPLES.sub(" ", texte).strip()
    return texte or None


def normalise_pour_comparaison(texte) -> str:
    """Clé de comparaison : minuscules, sans accents ni ponctuation finale.

    Sert à reconnaître deux textes "identiques" malgré la casse ou les accents
    ("C'est FAUX" == "c'est faux") : dédoublonnage, titres bouche-trou, mapping des labels.
    """
    texte = nettoie_texte(texte) or ""
    texte = unicodedata.normalize("NFKD", texte.lower())
    texte = "".join(c for c in texte if not unicodedata.combining(c))   # retire les accents
    return texte.strip(" .!?;:")


def supprime_titres_inexploitables(df: pd.DataFrame, titres_bouche_trou: list[str]) -> tuple[pd.DataFrame, dict]:
    """Supprime les lignes sans titre et celles dont le titre est un "bouche-trou" (ex. "cutouts")."""
    cles = df["title"].map(normalise_pour_comparaison)
    bouche_trou = {normalise_pour_comparaison(t) for t in titres_bouche_trou}

    sans_titre = cles.eq("")
    est_bouche_trou = cles.isin(bouche_trou) & ~sans_titre
    garder = ~(sans_titre | est_bouche_trou)
    suppressions = {"titre_vide": int(sans_titre.sum()), "titre_bouche_trou": int(est_bouche_trou.sum())}
    return df[garder].reset_index(drop=True), suppressions


def normalise_dates(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Convertit les dates (texte ISO) en vraies dates UTC.

    Si la date de publication manque, on utilise la date de l'affirmation (claim_date) :
    constaté en exploration pour 69 vérifications PolitiFact.
    """
    df = df.copy()
    for colonne in ("published_at", "collected_at", "claim_date"):
        if colonne in df.columns:
            df[colonne] = pd.to_datetime(df[colonne], utc=True, errors="coerce", format="ISO8601")

    manquantes_avant = int(df["published_at"].isna().sum())
    if "claim_date" in df.columns:
        df["published_at"] = df["published_at"].fillna(df["claim_date"])
    manquantes_apres = int(df["published_at"].isna().sum())

    details = {"dates_completees_par_claim_date": manquantes_avant - manquantes_apres,
               "dates_toujours_manquantes": manquantes_apres}
    return df, details


def normalise_sources(df: pd.DataFrame) -> pd.DataFrame:
    """Homogénéise l'origine de chaque publication.

    - source  : famille de source ("factcheck_lemonde.fr" -> "factcheck", "rss_bbc" -> "rss") ;
    - editeur : qui a publié ou vérifié ("lemonde.fr", "bbc", "reddit") ;
    - langue  : code ISO à 2 lettres en minuscules.
    """
    df = df.copy()
    df["editeur"] = df["source"].str.split("_", n=1).str[1]
    df["source"] = df["source"].str.split("_", n=1).str[0]
    df.loc[df["source"] == "fakeddit", "editeur"] = "reddit"
    df["language"] = df["language"].astype("string").str.lower().str.slice(0, 2)
    return df


def dedoublonne_par_titre(df: pd.DataFrame, types_source: list[str]) -> tuple[pd.DataFrame, int]:
    """Supprime les doublons de titre (même affirmation vérifiée plusieurs fois).

    Uniquement pour les types de source indiqués (Fact Check) ; on garde la plus récente.
    Pour Fakeddit, deux titres identiques peuvent accompagner deux images différentes :
    ils ne sont pas des doublons.
    """
    concernes = df["source_type"].isin(types_source)
    cle = df["title"].map(normalise_pour_comparaison)
    # Tri du plus récent au plus ancien : drop_duplicates garde la 1re occurrence
    ordre = df.assign(_cle=cle).sort_values("published_at", ascending=False, na_position="last")
    doublons = ordre[concernes.loc[ordre.index]].duplicated(subset=["source_type", "_cle"])
    a_supprimer = doublons[doublons].index
    return df.drop(index=a_supprimer).reset_index(drop=True), len(a_supprimer)


def dedoublonne_par_url(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """Supprime les publications dont l'URL a déjà été collectée sous un autre identifiant.

    Cas réel (run du 04/12/2026) : le flux RSS de la BBC a publié le même article deux fois,
    avec deux <guid> différents (…#2 et …#3), donc deux identifiants. La base impose
    UNIQUE (url) : sans ce dédoublonnage, le chargement échoue.
    On garde la PREMIÈRE collecte : c'est elle qui est déjà en base, la garder évite un
    conflit avec la ligne existante.
    """
    ordre = df.sort_values(["collected_at", "id"], na_position="last")
    doublons = ordre["url"].notna() & ordre.duplicated(subset=["url"])
    a_supprimer = doublons[doublons].index
    return df.drop(index=a_supprimer).reset_index(drop=True), len(a_supprimer)


def renomme_colonnes(df: pd.DataFrame, correspondance: dict[str, str]) -> pd.DataFrame:
    """Renomme les colonnes selon la configuration (noms techniques -> noms explicites)."""
    return df.rename(columns={k: v for k, v in correspondance.items() if k in df.columns})


# =============================================================================
# Enchaînement journalisé
# =============================================================================
def applique_nettoyage(df: pd.DataFrame, config: dict, journal: JournalTransformation) -> pd.DataFrame:
    """Applique toutes les étapes de nettoyage/normalisation, dans l'ordre, en les journalisant."""
    # 1. Textes
    journal.demarre_etape()
    modifies = {}
    for colonne in COLONNES_TEXTE:
        if colonne in df.columns:
            avant = df[colonne]
            df[colonne] = df[colonne].map(nettoie_texte)
            modifies[colonne] = int((avant.fillna("") != df[colonne].fillna("")).sum())
    journal.enregistre("nettoyage_textes", len(df), len(df), details={"valeurs_modifiees": modifies})

    # 2. Titres inexploitables
    journal.demarre_etape()
    avant = len(df)
    df, suppressions = supprime_titres_inexploitables(df, config["cleaning"]["placeholder_titles"])
    journal.enregistre("titres_inexploitables", avant, len(df), suppressions)

    # 3. Dates
    journal.demarre_etape()
    df, details = normalise_dates(df)
    journal.enregistre("normalisation_dates", len(df), len(df), details=details)

    # 4. Sources et langues
    journal.demarre_etape()
    df = normalise_sources(df)
    journal.enregistre("normalisation_sources", len(df), len(df), details={
        "sources": df["source"].value_counts().to_dict(),
        "langues": df["language"].value_counts().to_dict(),
    })

    # 5. Dédoublonnage
    journal.demarre_etape()
    avant = len(df)
    df, nb_doublons = dedoublonne_par_titre(df, config["deduplication"]["by_title_source_types"])
    journal.enregistre("dedoublonnage_titres", avant, len(df), {"meme_affirmation_deja_verifiee": nb_doublons})

    journal.demarre_etape()
    avant = len(df)
    df, nb_doublons = dedoublonne_par_url(df)
    journal.enregistre("dedoublonnage_url", avant, len(df), {"meme_url_deja_collectee": nb_doublons})

    # 6. Renommage
    journal.demarre_etape()
    renommees = [c for c in config["rename"] if c in df.columns]
    df = renomme_colonnes(df, config["rename"])
    journal.enregistre("renommage_colonnes", len(df), len(df), details={"colonnes_renommees": len(renommees)})
    return df
