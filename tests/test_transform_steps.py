"""Tests unitaires des étapes de transformation : lecture, nettoyage, labels, colonnes, contrôles."""

import pandas as pd
import pytest

from app.helpers.config import PROJECT_ROOT, load_config
from app.transform.checks import ErreurQualite, applique_controles, execute_controles
from app.transform.cleaning import (applique_nettoyage, dedoublonne_par_titre, dedoublonne_par_url,
                                    nettoie_texte,
                                    normalise_dates, normalise_pour_comparaison, normalise_sources,
                                    supprime_titres_inexploitables)
from app.transform.features import construit_texte_modele, genere_colonnes, part_majuscules
from app.transform.images import applique_images
from app.transform.journal import JournalTransformation
from app.transform.labels import applique_labels, charge_regles, classe_verdict, determine_usage
from app.transform.reader import aplatit_extra, lit_donnees_brutes, verifie_schema
from tests.donnees_transformation import ecrit_donnees_brutes

CONFIG = load_config(PROJECT_ROOT / "config" / "transform.yaml")
REGLES = charge_regles(PROJECT_ROOT / "config" / "label_mapping.yaml")


@pytest.fixture
def donnees(tmp_path):
    """Mini jeu de données brutes lu et aplati (entrée du nettoyage)."""
    ecrit_donnees_brutes(tmp_path / "raw")
    df, _ = lit_donnees_brutes(tmp_path / "raw")
    df, _ = verifie_schema(df, CONFIG["reading"]["required_fields"])
    return aplatit_extra(df)


@pytest.fixture
def transforme(donnees):
    """Mini jeu de données passé par tout le traitement (avant export)."""
    journal = JournalTransformation()
    df = applique_nettoyage(donnees, CONFIG, journal)
    df = applique_labels(df, REGLES, journal)
    df = applique_images(df, CONFIG, journal)
    return genere_colonnes(df, CONFIG, journal).set_index("id", drop=False)


# =============================================================================
# Lecture
# =============================================================================
def test_lecture_ignore_les_lignes_corrompues(tmp_path):
    ecrit_donnees_brutes(tmp_path / "raw")
    with (tmp_path / "raw" / "rss" / "2026-11-13.jsonl").open("a", encoding="utf-8") as f:
        f.write("{ligne corrompue\n")
    df, stats = lit_donnees_brutes(tmp_path / "raw")
    assert len(df) == 9 and stats["lignes_corrompues"] == 1


def test_lecture_dossier_vide(tmp_path):
    with pytest.raises(FileNotFoundError):
        lit_donnees_brutes(tmp_path)


def test_verifie_schema_rejette_avec_raison():
    df = pd.DataFrame({"id": ["a", "b", "a", "c"], "title": ["t", " ", "t", "t"]})
    valides, rejets = verifie_schema(df, ["id", "title"])
    assert valides["id"].tolist() == ["a", "c"]
    assert rejets == {"id_manquant": 0, "title_manquant": 1, "id_en_double": 1}


def test_verifie_schema_colonne_absente_bloquante():
    with pytest.raises(ValueError, match="title"):
        verifie_schema(pd.DataFrame({"id": ["a"]}), ["id", "title"])


def test_aplatit_extra_et_collision_de_noms():
    df = pd.DataFrame({"id": ["a", "b"], "source": ["x", "y"],
                       "extra": [{"subreddit": "pics", "source": "conflit"}, None]})
    plat = aplatit_extra(df)
    assert plat.loc[0, "subreddit"] == "pics" and pd.isna(plat.loc[1, "subreddit"])
    assert plat.loc[0, "extra_source"] == "conflit"          # pas d'écrasement de "source"
    assert "extra" not in plat.columns


# =============================================================================
# Nettoyage et normalisation
# =============================================================================
@pytest.mark.parametrize("brut, attendu", [
    ("L’AFP  dit​ :\n« cété »  ", "L'AFP dit : « cété »"),
    ("BREAKING : Texte INCHANGÉ !", "BREAKING : Texte INCHANGÉ !"),   # casse et ponctuation conservées
    ("   ", None),
    (None, None),
])
def test_nettoie_texte(brut, attendu):
    assert nettoie_texte(brut) == attendu


def test_normalise_pour_comparaison():
    assert normalise_pour_comparaison("  C’est FAUX ! ") == "c'est faux"
    assert normalise_pour_comparaison("Évènement") == normalise_pour_comparaison("evenement")


def test_supprime_titres_inexploitables():
    df = pd.DataFrame({"title": ["Cutouts", "Other Discussions.", "Vrai titre", None]})
    garde, suppressions = supprime_titres_inexploitables(df, ["cutouts", "other discussions"])
    assert garde["title"].tolist() == ["Vrai titre"]
    assert suppressions == {"titre_vide": 1, "titre_bouche_trou": 2}


def test_normalise_dates_repli_sur_claim_date():
    df = pd.DataFrame({"published_at": [None, "2026-11-05T10:00:00Z"],
                       "collected_at": ["2026-11-13T12:00:00Z"] * 2,
                       "claim_date": ["2025-01-01T00:00:00Z", None]})
    df, details = normalise_dates(df)
    assert str(df["published_at"].dt.tz) == "UTC"
    assert df.loc[0, "published_at"] == pd.Timestamp("2025-01-01", tz="UTC")
    assert details == {"dates_completees_par_claim_date": 1, "dates_toujours_manquantes": 0}


def test_normalise_sources():
    df = pd.DataFrame({"source": ["factcheck_lemonde.fr", "fakeddit", "rss_bbc"], "language": ["FR", "en", "en-gb"]})
    df = normalise_sources(df)
    assert df["source"].tolist() == ["factcheck", "fakeddit", "rss"]
    assert df["editeur"].tolist() == ["lemonde.fr", "reddit", "bbc"]
    assert df["language"].tolist() == ["fr", "en", "en"]


def test_dedoublonnage_garde_la_plus_recente_et_epargne_fakeddit():
    df = pd.DataFrame({
        "id": ["ancien", "recent", "fk_a", "fk_b"],
        "source_type": ["api", "api", "dataset", "dataset"],
        "title": ["Même affirmation", "même AFFIRMATION !", "My potato", "My potato"],
        "published_at": pd.to_datetime(["2025-01-01", "2026-01-01", "2019-01-01", "2019-01-01"], utc=True),
    })
    garde, supprimes = dedoublonne_par_titre(df, ["api"])
    assert supprimes == 1
    assert set(garde["id"]) == {"recent", "fk_a", "fk_b"}     # 2 posts Fakeddit au même titre gardés


def test_dedoublonnage_url_garde_la_premiere_collecte():
    # Cas réel du 04/12/2026 : même article BBC publié deux fois avec deux <guid> différents
    url = "https://www.bbc.co.uk/news/videos/c8752xd211k3o"
    df = pd.DataFrame({
        "id": ["rss_bbc_cc78", "rss_bbc_7035", "autre", "sans_url_1", "sans_url_2"],
        "url": [url, url, "https://exemple.fr/a", None, None],
        "collected_at": pd.to_datetime(["2026-12-04 11:57:49", "2026-12-04 11:57:44",
                                        "2026-12-04 12:00:00", "2026-12-04 12:00:00", "2026-12-04 12:00:00"],
                                       utc=True),
    })
    garde, supprimes = dedoublonne_par_url(df)
    assert supprimes == 1
    assert set(garde["id"]) == {"rss_bbc_7035", "autre", "sans_url_1", "sans_url_2"}   # URL absente : pas un doublon


def test_nettoyage_complet_journalise(donnees):
    journal = JournalTransformation()
    df = applique_nettoyage(donnees, CONFIG, journal)
    assert len(df) == 7                                       # 9 - "Cutouts" - doublon fc3
    assert {"titre", "verdict_original", "date_publication"} <= set(df.columns)   # renommage
    etapes = {e.nom: e for e in journal.etapes}
    assert etapes["titres_inexploitables"].suppressions == {"titre_bouche_trou": 1}
    assert etapes["dedoublonnage_titres"].suppressions == {"meme_affirmation_deja_verifiee": 1}
    assert df.loc[df["id"] == "fc1", "texte"].isna().sum() == 0


# =============================================================================
# Labels
# =============================================================================
@pytest.mark.parametrize("verdict, classe", [
    ("FAUX", "faux"), ("C’est faux", "faux"), ("Pants on Fire!", "faux"), ("Mostly False", "faux"),
    ("False. This isn't a real offer from Tesco.", "faux"),
    ("Faux. Il s'agit d'un montage.", "contenu_manipule"),      # règle plus précise testée avant "faux"
    ("PARTIELLEMENT FAUX", "incertain"),                        # "incertain" testé avant "faux"
    ("Half True", "incertain"), ("Mixture", "incertain"),
    ("Image générée par IA", "genere_ia"), ("AI-generated", "genere_ia"),
    ("Trompeur", "trompeur"), ("Miscaptioned", "trompeur"), ("Manque de contexte", "trompeur"),
    ("Originated as Satire", "satire"),
    ("True", "vrai"), ("Mostly True", "vrai"), ("Correct Attribution", "vrai"),
    ("Le gouvernement dément formellement.", "non_reconnu"),
])
def test_classe_verdict(verdict, classe):
    assert classe_verdict(verdict, REGLES) == classe


def test_binaire_et_usage():
    assert REGLES.binaire("trompeur") == "faux" and REGLES.binaire("vrai") == "vrai"
    assert REGLES.binaire("incertain") is None and REGLES.binaire(None) is None
    assert determine_usage("factcheck", "faux") == "entrainement"
    assert determine_usage("rss", None) == "inference"
    assert determine_usage("factcheck", None) == "exclu"


def test_mapping_invalide_detecte_au_chargement(tmp_path):
    contenu = (PROJECT_ROOT / "config" / "label_mapping.yaml").read_text(encoding="utf-8")
    fichier = tmp_path / "mapping.yaml"
    fichier.write_text(contenu.replace("classe: trompeur", "classe: trompeuer"), encoding="utf-8")
    with pytest.raises(ValueError, match="trompeuer"):
        charge_regles(fichier)


def test_labels_sur_le_mini_jeu(transforme):
    attendu = {   # id: (classe_fine, label_binaire, usage)
        "fc1": ("faux", "faux", "entrainement"),
        "fc2": ("incertain", None, "exclu"),
        "fc4": ("non_reconnu", None, "exclu"),
        "fk2": ("contenu_manipule", "faux", "entrainement"),
        "fk3": ("vrai", "vrai", "entrainement"),
        "rss1": (None, None, "inference"),
    }
    for id_, (classe, binaire, usage) in attendu.items():
        ligne = transforme.loc[id_]
        assert (None if pd.isna(ligne["classe_fine"]) else ligne["classe_fine"]) == classe, id_
        assert (None if pd.isna(ligne["label_binaire"]) else ligne["label_binaire"]) == binaire, id_
        assert ligne["usage"] == usage, id_
    assert transforme.loc["fc1", "verdict_original"] == "FAUX"     # verdict d'origine intact


# =============================================================================
# Images (sans téléchargement) et colonnes générées
# =============================================================================
def test_validation_images_sur_le_mini_jeu(transforme):
    assert transforme.loc["fc1", "image_valide"]
    assert transforme.loc["fk3", "motif_image_invalide"] == "http_404"
    assert transforme.loc["fk4", "motif_image_invalide"] == "trop_petite"
    assert transforme.loc["fc2", "motif_image_invalide"] == "page_http_403"


def test_pas_de_fuite_du_verdict_dans_texte_modele(transforme):
    # Fact Check : le texte ("Non, l'État ne rachète pas...") contient la réponse -> exclu
    assert transforme.loc["fc1", "texte_modele"] == transforme.loc["fc1", "titre"]
    assert "Non" not in transforme.loc["fc1", "texte_modele"]
    # RSS : le chapô ne contient pas de verdict -> inclus
    assert transforme.loc["rss1", "texte_modele"].endswith("Chapô de l'article")


def test_colonnes_generees(transforme):
    assert transforme.loc["fc1", "label_binaire_num"] == 1          # faux = classe à détecter
    assert transforme.loc["fk3", "label_binaire_num"] == 0
    assert pd.isna(transforme.loc["rss1", "label_binaire_num"])
    assert transforme.loc["fk2", "titre_court"]                     # "My potato" : 2 mots
    assert transforme.loc["fc1", "fiabilite_label"] == "elevee"
    assert transforme.loc["fk2", "fiabilite_label"] == "moyenne"
    assert transforme.loc["fc2", "annee_publication"] == 2025       # date issue de claim_date
    est_multi = transforme["est_multimodale"]
    assert est_multi["fc1"] and est_multi["fk2"] and est_multi["rss1"]
    assert not est_multi["fk3"] and not est_multi["fk4"] and not est_multi["fc2"]


def test_fonctions_de_colonnes():
    assert construit_texte_modele("Titre", "Texte", inclure_texte=True) == "Titre Texte"
    assert construit_texte_modele("Titre", "Texte", inclure_texte=False) == "Titre"
    assert part_majuscules("BREAKING news") == 66.7         # 8 majuscules sur 12 lettres
    assert part_majuscules("123 !") is None


# =============================================================================
# Contrôles qualité
# =============================================================================
def test_controles_reussis_sur_donnees_valides(transforme):
    controles = applique_controles(transforme.reset_index(drop=True), set(REGLES.classes), JournalTransformation())
    assert all(c.reussi for c in controles)


@pytest.mark.parametrize("corruption, controle", [
    (lambda df: df.assign(id="meme_id"), "identifiants_uniques"),
    (lambda df: df.assign(url="https://meme-url.fr"), "urls_uniques"),
    (lambda df: df.assign(label_binaire="peut-etre"), "label_binaire_autorise"),
    (lambda df: df.assign(classe_fine="inventee"), "classe_fine_autorisee"),
    (lambda df: df.assign(usage="entrainement"), "usage_coherent_avec_label"),
    (lambda df: df.assign(image_valide=False), "multimodale_a_une_image_valide"),
])
def test_controles_bloquants_detectent_les_erreurs(transforme, corruption, controle):
    corrompu = corruption(transforme.reset_index(drop=True))
    with pytest.raises(ErreurQualite, match=controle):
        applique_controles(corrompu, set(REGLES.classes), JournalTransformation())


def test_avertissement_ne_bloque_pas(transforme):
    df = transforme.reset_index(drop=True).assign(langue="de")
    controles = applique_controles(df, set(REGLES.classes), JournalTransformation())   # pas d'exception
    assert not next(c for c in controles if c.nom == "langue_attendue").reussi


def test_controle_fichiers_images(transforme, tmp_path):
    df = transforme.reset_index(drop=True).assign(image_chemin="data/images/absente.jpg")
    controle = next(c for c in execute_controles(df, set(REGLES.classes), tmp_path)
                    if c.nom == "fichiers_images_existent")
    assert controle.lignes_en_echec == int(df["est_multimodale"].sum())
