"""Tests du monitoring (étape 6) : mesure des ressources, compteurs HTTP, journal des alertes."""

import json

import pytest
import requests

from app.helpers import http_client
from app.monitoring.alertes import ecrit_alerte, lit_alertes
from app.monitoring.ressources import MesureRessources


# =============================================================================
# Mesure des ressources
# =============================================================================
def test_mesure_ressources_cpu_et_duree():
    with MesureRessources() as mesure:
        sum(i * i for i in range(300_000))           # un peu de calcul
    r = mesure.resultat()
    assert set(r) == {"duree_s", "cpu_s", "memoire_max_mo", "requetes_http", "mo_telecharges"}
    assert r["duree_s"] >= 0 and r["cpu_s"] >= 0
    assert r["requetes_http"] == 0 and r["mo_telecharges"] == 0


def test_mesure_ne_masque_pas_les_exceptions():
    with pytest.raises(ZeroDivisionError):
        with MesureRessources():
            1 / 0


def test_resultat_avant_la_fin_interdit():
    with MesureRessources() as mesure:
        with pytest.raises(RuntimeError):
            mesure.resultat()


def test_mesure_compte_les_requetes_http_de_la_tache():
    http_client.COMPTEURS["requetes"] = 5                 # requêtes d'avant : non comptées
    with MesureRessources() as mesure:
        for taille in ("1048576", "1048576", None):       # 2 Mo annoncés + 1 réponse sans taille
            reponse = requests.Response()
            if taille:
                reponse.headers["Content-Length"] = taille
            http_client._compte_reponse(reponse)
    r = mesure.resultat()
    assert r["requetes_http"] == 3 and r["mo_telecharges"] == 2.0


def test_le_client_http_enregistre_le_hook():
    client = http_client.HttpClient(user_agent="test")
    assert http_client._compte_reponse in client.session.hooks["response"]
    client.close()


# =============================================================================
# Journal des alertes
# =============================================================================
def test_ecrit_et_relit_les_alertes(tmp_path):
    ecrit_alerte(tmp_path, "attention", "nouvelle_tentative", "extraction_rss : Timeout",
                 run_id="run_1", tache="extraction.extraction_rss", details={"tentative": 1})
    ecrit_alerte(tmp_path, "alerte", "echec_tache", "x" * 2000, run_id="run_1")
    alertes = lit_alertes(tmp_path)
    assert [a["niveau"] for a in alertes] == ["attention", "alerte"]       # ordre conservé
    assert alertes[0]["details"] == {"tentative": 1}
    assert len(alertes[1]["message"]) == 500                                 # message tronqué


def test_niveau_inconnu_refuse(tmp_path):
    with pytest.raises(ValueError, match="Niveau"):
        ecrit_alerte(tmp_path, "critique", "echec_tache", "message")


def test_ligne_corrompue_ignoree(tmp_path):
    ecrit_alerte(tmp_path, "alerte", "echec_tache", "ok")
    with (tmp_path / "alertes.jsonl").open("a", encoding="utf-8") as f:
        f.write("{ligne coupée\n" + json.dumps({"niveau": "attention"}) + "\n")
    assert len(lit_alertes(tmp_path)) == 2


def test_aucune_alerte(tmp_path):
    assert lit_alertes(tmp_path) == []
