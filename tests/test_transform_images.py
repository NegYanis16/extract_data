"""Tests du téléchargement et de la validation des images (réseau simulé par FakeHttp)."""

import pandas as pd
import pytest

from app.helpers.config import PROJECT_ROOT, load_config
from app.transform.images import (IndexImages, applique_images, compte_publications_par_image,
                                  telecharge_image, valide_image)
from app.transform.journal import JournalTransformation
from tests.conftest import FakeHttp, FakeResponse, image_response

CONFIG = load_config(PROJECT_ROOT / "config" / "transform.yaml")
FORMATS = ["JPEG", "PNG"]


@pytest.mark.parametrize("statut, largeur, hauteur, nb, attendu", [
    ("ok", 300, 300, 1, None),
    ("ok", 50, 300, 1, "trop_petite"),
    ("ok", None, None, 1, "trop_petite"),
    ("ok", 300, 300, 4, "image_partagee"),
    ("ok", 300, 300, 3, None),                 # exactement la limite : accepté
    ("http_404", None, None, None, "http_404"),
    (None, None, None, None, "url_absente"),
])
def test_valide_image(statut, largeur, hauteur, nb, attendu):
    assert valide_image(statut, largeur, hauteur, nb, taille_min=100, partage_max=3) == attendu


def test_compte_publications_par_image_par_url_puis_par_empreinte():
    df = pd.DataFrame({"image_url": ["u1", "u1", "u2", None]})
    assert compte_publications_par_image(df).tolist()[:3] == [2, 2, 1]
    # Deux URL différentes, même contenu (même empreinte) -> même image
    df["image_empreinte"] = ["h1", "h1", "h1", None]
    assert compte_publications_par_image(df).tolist()[:3] == [3, 3, 3]


def test_telecharge_image_ok_et_nommage_par_empreinte(tmp_path):
    http = FakeHttp({"https://img/": image_response("PNG")})
    r1 = telecharge_image(http, "https://img/a.png", tmp_path, FORMATS, 10)
    r2 = telecharge_image(http, "https://img/copie.png", tmp_path, FORMATS, 10)
    assert r1.statut == "ok" and r1.format == "PNG" and len(r1.empreinte) == 64
    assert r1.chemin == r2.chemin == f"{r1.empreinte}.png"
    assert len(list(tmp_path.iterdir())) == 1               # même contenu -> un seul fichier


@pytest.mark.parametrize("reponse, statut", [
    (FakeResponse(404), "http_404"),
    (FakeResponse(200, b"pas une image"), "fichier_corrompu"),
    (image_response("GIF"), "format_refuse:GIF"),
])
def test_telecharge_image_echecs(tmp_path, reponse, statut):
    http = FakeHttp({"https://img/": reponse})
    assert telecharge_image(http, "https://img/x", tmp_path, FORMATS, 10).statut == statut


def test_telecharge_image_trop_volumineuse(tmp_path):
    http = FakeHttp({"https://img/": FakeResponse(200, b"x" * 2_000_000)})
    assert telecharge_image(http, "https://img/x", tmp_path, FORMATS, taille_max_mo=1).statut == "trop_volumineuse"


def _df_images():
    return pd.DataFrame({"source": ["rss", "rss", "fakeddit"], "statut_image": ["ok", "ok", "ok"],
                         "image_url": ["https://img/a.png", "https://img/b.png", "https://mort/c.png"],
                         "image_largeur": [200] * 3, "image_hauteur": [200] * 3})


def test_applique_images_avec_telechargement_et_index(tmp_path):
    routes = {"https://img/": image_response("PNG"), "https://mort/": FakeResponse(404)}
    dossier = tmp_path / "images"

    http1 = FakeHttp(routes)
    df = applique_images(_df_images(), CONFIG, JournalTransformation(), http1, dossier, telecharger=True)
    assert len(http1.calls) == 3
    assert df["image_chemin"].iloc[0].startswith("data/images/")      # chemin portable avec "/"
    assert df["nb_publications_image"].tolist()[:2] == [2, 2]          # même contenu sous 2 URL
    assert df["statut_image"].iloc[2] == "telechargement_http_404"    # lien mort depuis l'extraction
    assert df["image_valide"].tolist() == [True, True, False]

    # 2e exécution : tout vient de l'index, aucune requête réseau
    http2 = FakeHttp(routes)
    df2 = applique_images(_df_images(), CONFIG, JournalTransformation(), http2, dossier, telecharger=True)
    assert http2.calls == []
    assert df2.equals(df)


def test_index_retelecharge_si_fichier_supprime(tmp_path):
    dossier = tmp_path / "images"
    http = FakeHttp({"https://img/": image_response("PNG")})
    applique_images(_df_images().head(1), CONFIG, JournalTransformation(), http, dossier, telecharger=True)
    for fichier in dossier.glob("*.png"):
        fichier.unlink()
    assert not IndexImages(dossier).connue("https://img/a.png", dossier)


def test_telechargement_sans_client_http():
    with pytest.raises(ValueError):
        applique_images(_df_images(), CONFIG, JournalTransformation(), telecharger=True)
