"""Tests du découpage en tables normalisées (app/load/postgres.py), sans base de données.

Le jeu de données d'entrée est produit par le vrai pipeline de transformation sur le mini jeu
de données de tests/donnees_transformation.py (7 publications après nettoyage).
"""

from datetime import datetime

import numpy as np
import pandas as pd
import pytest

import run_transformation
from app.load.postgres import COLONNES_PUBLICATION, VERIFICATEUR_FAKEDDIT, _en_lignes, decoupe_en_tables
from tests.test_run_transformation import projet  # noqa: F401  (fixture réutilisée)


@pytest.fixture
def jeu_de_donnees(projet):  # noqa: F811
    dossier, config = projet
    assert run_transformation.main(["--config", config, "--log-level", "WARNING"]) == run_transformation.EXIT_OK
    return pd.read_parquet(dossier / "processed" / "publications.parquet")


def test_une_ligne_par_publication(jeu_de_donnees):
    tables = decoupe_en_tables(jeu_de_donnees)
    assert len(tables.publications) == len(jeu_de_donnees) == 7
    assert tables.publications.columns.tolist() == COLONNES_PUBLICATION
    assert tables.publications["id"].is_unique


def test_verdicts_jamais_pour_le_rss(jeu_de_donnees):
    """R7 : une publication RSS n'a jamais de verdict ; les autres en ont exactement un."""
    tables = decoupe_en_tables(jeu_de_donnees)
    ids_rss = set(jeu_de_donnees.loc[jeu_de_donnees["source"] == "rss", "id"])
    assert ids_rss and not ids_rss & set(tables.verdicts["publication_id"])
    assert len(tables.verdicts) == len(jeu_de_donnees) - len(ids_rss)
    assert tables.verdicts["publication_id"].is_unique


def test_fakeddit_a_un_verificateur(jeu_de_donnees):
    """Fakeddit n'a pas de fact-checker : son vérificateur est la supervision distante."""
    tables = decoupe_en_tables(jeu_de_donnees)
    assert tables.verdicts["verificateur"].notna().all()
    fakeddit = tables.verificateurs.set_index("nom").loc[VERIFICATEUR_FAKEDDIT]
    assert fakeddit["type"] == "distant_supervision"


def test_references_et_images_sans_doublon(jeu_de_donnees):
    tables = decoupe_en_tables(jeu_de_donnees)
    assert set(tables.sources["nom"]) == {"factcheck", "fakeddit", "rss"}
    assert tables.editeurs["role"].notna().all()           # chaque type de source a un rôle
    assert tables.images["url_image"].is_unique
    assert tables.images["url_image"].notna().all()
    # Toute image référencée par une publication existe dans la table image (clé étrangère)
    references = set(tables.publications["url_image"].dropna())
    assert references <= set(tables.images["url_image"])


def test_conversion_en_types_python(jeu_de_donnees):
    """psycopg2 ne sait pas envoyer les types numpy / pandas : tout doit être natif ou None."""
    lignes = _en_lignes(decoupe_en_tables(jeu_de_donnees).publications)
    for ligne in lignes:
        for valeur in ligne:
            assert not isinstance(valeur, (np.generic, pd.Timestamp)) and valeur is not pd.NA
    date = lignes[0][COLONNES_PUBLICATION.index("date_publication")]
    assert isinstance(date, datetime) and date.tzinfo is not None   # fuseau UTC conservé
