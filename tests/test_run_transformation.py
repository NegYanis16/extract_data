"""Tests de bout en bout du pipeline de transformation (run_transformation.py)."""

import json

import pandas as pd
import pytest
import yaml

import run_transformation
from app.helpers.config import PROJECT_ROOT
from app.transform.checks import Controle
from tests.donnees_transformation import ecrit_donnees_brutes


@pytest.fixture
def projet(tmp_path):
    """Configuration de transformation pointant vers un dossier temporaire avec le mini jeu de données."""
    ecrit_donnees_brutes(tmp_path / "raw")
    config = yaml.safe_load((PROJECT_ROOT / "config" / "transform.yaml").read_text(encoding="utf-8"))
    config["paths"].update({
        "raw_dir": str(tmp_path / "raw"), "processed_dir": str(tmp_path / "processed"),
        "images_dir": str(tmp_path / "images"), "reports_dir": str(tmp_path / "rapports"),
        "label_mapping": str(PROJECT_ROOT / "config" / "label_mapping.yaml"),
    })
    chemin = tmp_path / "transform.yaml"
    chemin.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")
    return tmp_path, str(chemin)


def dernier_rapport(dossier):
    return json.loads(sorted((dossier / "rapports").glob("*.json"))[-1].read_text(encoding="utf-8"))


def test_pipeline_complet(projet):
    dossier, config = projet
    assert run_transformation.main(["--config", config, "--log-level", "WARNING"]) == run_transformation.EXIT_OK

    df = pd.read_parquet(dossier / "processed" / "publications.parquet")
    assert len(df) == 7
    assert df.columns[:3].tolist() == ["id", "source", "editeur"]              # ordre lisible
    assert not {"extra", "label_6_way_name", "has_image"} & set(df.columns)   # colonnes retirées
    assert str(df["date_publication"].dt.tz) == "UTC"                           # types conservés
    assert df["label_binaire_num"].dtype == "Int64"

    csv = pd.read_csv(dossier / "processed" / "publications.csv", sep=";", encoding="utf-8-sig")
    assert len(csv) == 7 and "titre" in csv.columns

    rapport = dernier_rapport(dossier)
    assert rapport["statut"] == "succes"
    assert rapport["resultat"]["usage"] == {"entrainement": 4, "exclu": 2, "inference": 1}
    assert [e["nom"] for e in rapport["etapes"]][0] == "lecture" and rapport["etapes"][-1]["nom"] == "export"
    assert len([k for k in rapport["empreintes_entrees"] if k.endswith(".jsonl")]) == 3


def test_pipeline_reproductible(projet):
    dossier, config = projet
    run_transformation.main(["--config", config, "--log-level", "WARNING"])
    premier = pd.read_parquet(dossier / "processed" / "publications.parquet")
    run_transformation.main(["--config", config, "--log-level", "WARNING"])
    second = pd.read_parquet(dossier / "processed" / "publications.parquet")
    assert premier.equals(second)


def test_echec_qualite_n_exporte_rien(projet, monkeypatch):
    dossier, config = projet
    monkeypatch.setattr("app.transform.checks.execute_controles",
                        lambda *a, **k: [Controle("controle_simule", True, 3)])
    assert run_transformation.main(["--config", config, "--log-level", "WARNING"]) == run_transformation.EXIT_QUALITE
    assert not (dossier / "processed" / "publications.parquet").exists()
    rapport = dernier_rapport(dossier)                                          # rapport écrit malgré l'échec
    assert rapport["statut"] == "echec_qualite" and "controle_simule" in rapport["erreur"]


def test_configuration_absente():
    assert run_transformation.main(["--config", "absente.yaml"]) == run_transformation.EXIT_CONFIG


def test_donnees_brutes_absentes(projet):
    dossier, config = projet
    for fichier in (dossier / "raw").rglob("*.jsonl"):
        fichier.unlink()
    assert run_transformation.main(["--config", config, "--log-level", "WARNING"]) == run_transformation.EXIT_CONFIG
    assert dernier_rapport(dossier)["statut"] == "echec_entree"
