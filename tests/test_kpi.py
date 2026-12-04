"""Tests du calcul des KPI (étape 6) : seuils, KPI d'un run, historique, coût, collecte des bilans."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from app.monitoring.alertes import alerte_seuils, lit_alertes
from app.monitoring.collecte import charge_config, lit_bilans, taille_dossiers_go
from app.monitoring.kpi import (ALERTE, ATTENTION, INCONNU, OK, cout_mensuel_eur, etat_global, evalue,
                                evalue_tous, fraicheur_h, historique_runs, kpi_du_run, nouvelles_tentatives,
                                taux_succes, valeurs_courantes)

CONFIG = charge_config()
MAINTENANT = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)


def bilan_reussi(**modifs) -> dict:
    """Bilan d'un run réussi au format écrit par le DAG (valeurs proches du run du 04/12/2026)."""
    bilan = {
        "run_id": "run_ok", "statut": "succes", "date": "2026-12-04T12:43:31", "duree_run_s": 333.0,
        "lignes_brutes": 1000,
        "extraction": [{"source": "fakeddit", "statuts_images": {"ok": 90, "http_404": 10}},
                       {"source": "rss", "statuts_images": {"ok": 5, "url_absente": 3}}],
        "transformation": {"lecture": 1000, "colonnes": 970},
        "controles_qualite": {"total": 15, "reussis": 15, "avertissements": {}},
        "export": {"publications": 970, "label_binaire": {"faux": 600, "vrai": 400}},
        "verification": {"publications_manquantes": 0, "violations_regles": {}, "auteurs_non_chiffres": 0,
                         "publications_en_base": 970, "entrainement_multimodal": 776},
        "ressources": {
            "extraction.extraction_fakeddit": {"duree_s": 200, "cpu_s": 9, "memoire_max_mo": 350,
                                               "requetes_http": 1200, "mo_telecharges": 100, "timeout_s": 3600},
            "transformation.images": {"duree_s": 110, "cpu_s": 6, "memoire_max_mo": 400,
                                      "requetes_http": 1100, "mo_telecharges": 95, "timeout_s": 3600},
        },
    }
    bilan.update(modifs)
    return bilan


# =============================================================================
# Comparaison aux seuils
# =============================================================================
@pytest.mark.parametrize("valeur, etat", [(97, OK), (95, OK), (94.9, ATTENTION), (90, ATTENTION),
                                          (89.9, ALERTE), (None, INCONNU)])
def test_evalue_sens_min(valeur, etat):
    assert evalue(valeur, {"sens": "min", "attention": 95, "alerte": 90}) == etat


@pytest.mark.parametrize("valeur, etat", [(0, OK), (1, ALERTE)])
def test_evalue_zero_tolerance(valeur, etat):
    # Violations de règles : la 1re suffit à déclencher l'alerte
    assert evalue(valeur, {"sens": "max", "attention": 0, "alerte": 0}) == etat


def test_evalue_avertissements_un_puis_deux():
    definition = CONFIG["kpi"]["controles_avertissements"]
    assert [evalue(v, definition) for v in (0, 1, 2)] == [OK, ATTENTION, ALERTE]


def test_sens_invalide_refuse():
    with pytest.raises(ValueError):
        evalue(1, {"sens": "egal", "attention": 0, "alerte": 0})


def test_config_coherente():
    """Chaque KPI a ses champs, et le seuil rouge est au-delà (ou égal) du seuil orange."""
    for cle, d in CONFIG["kpi"].items():
        assert {"libelle", "famille", "unite", "sens", "attention", "alerte", "question"} <= set(d), cle
        assert d["famille"] in ("precision", "rapidite", "cout"), cle
        if d["sens"] == "max":
            assert d["alerte"] >= d["attention"], cle
        else:
            assert d["alerte"] <= d["attention"], cle


def test_etat_global_est_le_pire():
    resultats = evalue_tous({"taux_entrees_valides": 97, "duree_run_min": 45}, CONFIG)
    assert etat_global(resultats) == ATTENTION           # 45 min > 30 (orange), les autres inconnus ou ok
    assert etat_global(evalue_tous({}, CONFIG)) == INCONNU


# =============================================================================
# KPI d'un run
# =============================================================================
def test_kpi_du_run():
    v = kpi_du_run(bilan_reussi())
    assert v["taux_entrees_valides"] == 97.0
    assert v["taux_images_valides"] == 90.5               # 95 ok / 105 (les 3 « url_absente » exclues)
    assert v["controles_bloquants_en_echec"] == 0 and v["controles_avertissements"] == 0
    assert v["violations_regles_base"] == 0
    assert v["part_entrainement_multimodal"] == 80.0
    assert v["part_label_faux"] == 60.0
    assert v["duree_run_min"] == 5.5
    assert v["part_timeout_tache"] == 5.6                 # 200 s sur 3 600 s
    assert v["cpu_run_min"] == 0.25 and v["memoire_max_mo"] == 400
    assert v["requetes_http_run"] == 2300 and v["volume_telecharge_mo"] == 195


def test_kpi_d_un_ancien_bilan_sans_ressources():
    """Bilans d'avant l'étape 6 : pas de ressources, pas de lignes_brutes -> KPI inconnus ou repli."""
    ancien = bilan_reussi()
    for cle in ("ressources", "lignes_brutes", "duree_run_s"):
        ancien.pop(cle)
    ancien["controles_qualite"] = {"total": 14, "reussis": 13}
    v = kpi_du_run(ancien)
    assert v["taux_entrees_valides"] == 97.0             # repli sur transformation.lecture
    assert v["controles_avertissements"] == 1
    assert v["duree_run_min"] is None and v["memoire_max_mo"] is None and v["requetes_http_run"] is None


# =============================================================================
# Historique
# =============================================================================
def test_taux_succes_sur_la_fenetre():
    runs = [{"statut": "succes", "date": MAINTENANT - timedelta(days=1)},
            {"statut": "echec", "date": MAINTENANT - timedelta(days=2)},
            {"statut": "en_cours", "date": MAINTENANT},                      # ignoré
            {"statut": "echec", "date": MAINTENANT - timedelta(days=30)}]   # hors fenêtre
    assert taux_succes(runs, MAINTENANT, 7) == 50.0
    assert taux_succes([], MAINTENANT, 7) is None


def test_fraicheur_et_tentatives():
    assert fraicheur_h(MAINTENANT - timedelta(hours=30), MAINTENANT) == 30.0
    assert fraicheur_h(None, MAINTENANT) is None
    assert nouvelles_tentatives([1, 1, 3, 2]) == 3
    assert nouvelles_tentatives([]) is None


def test_historique_sans_airflow_regroupe_par_run():
    bilans = [{"run_id": "r1", "statut": "echec", "date": MAINTENANT - timedelta(hours=2)},
              {"run_id": "r1", "statut": "succes", "date": MAINTENANT - timedelta(hours=1), "duree_run_s": 600},
              {"run_id": "r2", "statut": "echec", "date": MAINTENANT},
              {"run_id": "r2", "statut": "echec", "date": MAINTENANT}]   # 2 tâches en échec, 1 seul run
    runs = {r["run_id"]: r for r in historique_runs({"bilans": bilans})}
    assert len(runs) == 2
    assert runs["r1"]["statut"] == "succes" and runs["r1"]["duree_min"] == 10.0
    assert runs["r2"]["statut"] == "echec"


def test_valeurs_courantes_avec_airflow_et_base():
    bilan = bilan_reussi(date=datetime(2026, 12, 4, 10, tzinfo=timezone.utc))
    donnees = {
        "bilans": [bilan],
        "stockage_go": {"data/images": 0.5, "data/raw": 0.1},
        "runs_airflow": [{"run_id": "run_ok", "statut": "succes", "date": MAINTENANT - timedelta(hours=2)},
                         {"run_id": "run_ko", "statut": "echec", "date": MAINTENANT - timedelta(days=1)}],
        "taches_airflow": [{"run_id": "run_ok", "tentative": 1}, {"run_id": "run_ok", "tentative": 3}],
        "base": {"compteurs": {"dernier_chargement_reussi": MAINTENANT - timedelta(hours=2),
                               "violations_regles": 0, "taille_base_octets": 0.4 * 1024 ** 3}},
    }
    v = valeurs_courantes(donnees, CONFIG, MAINTENANT)
    assert v["fraicheur_h"] == 2.0 and v["taux_succes_runs"] == 50.0
    assert v["nouvelles_tentatives"] == 2
    assert v["stockage_total_go"] == 1.0
    assert v["cout_estime_mois_eur"] is not None and v["taux_entrees_valides"] == 97.0


def test_cout_mensuel():
    hypotheses = {"eur_par_heure_cpu": 0.04, "eur_par_go_ram_heure": 0.005,
                  "eur_par_go_stockage_mois": 0.10, "runs_par_mois": 30}
    # 1 h CPU x 0,04 + 1 Go x 1 h x 0,005 = 0,045 €/run ; x 30 = 1,35 € ; + 10 Go x 0,10 = 1 €
    assert cout_mensuel_eur({"cpu_run_min": 60, "memoire_max_mo": 1024, "duree_run_min": 60},
                            10, hypotheses) == 2.35
    assert cout_mensuel_eur({}, 10, hypotheses) is None


# =============================================================================
# Alertes de seuil
# =============================================================================
def test_alerte_seuils_et_anti_rappel(tmp_path):
    resultats = evalue_tous({"fraicheur_h": 72, "taux_entrees_valides": 97}, CONFIG)
    ecrites = alerte_seuils(tmp_path, resultats, "run_1", delai_rappel_h=24, maintenant=MAINTENANT)
    assert [a["details"]["kpi"] for a in ecrites] == ["fraicheur_h"]          # seul le rouge
    assert "supérieur au seuil d'alerte 48" in ecrites[0]["message"]
    # Une heure plus tard : même situation, pas de nouvelle alerte (délai de rappel de 24 h)
    plus_tard = datetime.now(timezone.utc) + timedelta(hours=1)
    assert alerte_seuils(tmp_path, resultats, "run_2", delai_rappel_h=24, maintenant=plus_tard) == []
    assert len(lit_alertes(tmp_path)) == 1


# =============================================================================
# Collecte (fichiers)
# =============================================================================
def test_lit_bilans_anciens_et_nouveaux(tmp_path):
    (tmp_path / "logs").mkdir()
    rapport = {"label_binaire": {"faux": 3, "vrai": 1}}
    (tmp_path / "rapport.json").write_text(json.dumps(rapport), encoding="utf-8")
    ancien = {"run_id": "ancien", "date": "2026-11-20T13:50:00", "export": {"rapport": "rapport.json"}}
    echec = {"run_id": "ko", "statut": "echec", "date": "2026-12-04T12:00:00+00:00"}
    (tmp_path / "logs" / "etl_a.json").write_text(json.dumps(ancien), encoding="utf-8")
    (tmp_path / "logs" / "echec_b.json").write_text(json.dumps(echec), encoding="utf-8")
    (tmp_path / "logs" / "etl_c.json").write_text("{corrompu", encoding="utf-8")
    bilans = lit_bilans(tmp_path / "logs", racine=tmp_path)
    assert [b["run_id"] for b in bilans] == ["ancien", "ko"]                   # tri par date, corrompu ignoré
    assert bilans[0]["statut"] == "succes" and bilans[0]["label_binaire"] == {"faux": 3, "vrai": 1}
    assert bilans[0]["date"].tzinfo is not None


def test_taille_dossiers(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "f.bin").write_bytes(b"0" * 1024 ** 2)
    tailles = taille_dossiers_go(tmp_path, ["data", "absent"])
    assert tailles == {"data": 0.001, "absent": 0.0}
