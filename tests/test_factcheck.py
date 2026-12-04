"""Tests de l'extracteur Google Fact Check (API simulée, pages de vérification simulées)."""

import json

import pytest

from app.extractors.factcheck import FactCheckExtractor
from tests.conftest import GENERAL_CONFIG, FakeHttp, FakeResponse, image_response

API_URL = "https://factchecktools.test/claims:search"
SECRET = "CLE-SECRETE-123"


def claim(site, n, rating="Faux"):
    return {
        "text": f"Affirmation {n}",
        "claimant": "Un compte",
        "claimDate": "2026-10-13T00:00:00Z",
        "claimReview": [{
            "publisher": {"name": site, "site": site},
            "url": f"https://www.{site}/verif-{n}",
            "title": f"Vérification {n}",
            "reviewDate": "2026-11-05T16:28:00Z",
            "textualRating": rating,
            "languageCode": "fr",
        }],
    }


def page_with_og(image_url):
    return FakeResponse(200, f'<html><head><meta property="og:image" content="{image_url}"></head></html>'.encode())


@pytest.fixture
def api_key(monkeypatch):
    monkeypatch.setenv("TEST_FC_KEY", SECRET)


def make_extractor(http, raw_dir, publishers, **extra_config):
    config = {"api_url": API_URL, "api_key_env": "TEST_FC_KEY", "page_size": 2, "max_pages": 3,
              "publishers": publishers, **extra_config}
    return FactCheckExtractor(config, GENERAL_CONFIG, http, raw_dir)


def read_rows(raw_dir):
    return [json.loads(line) for f in (raw_dir / "factcheck").glob("*.jsonl")
            for line in f.read_text(encoding="utf-8").splitlines()]


def test_factcheck_pagination_parsing_and_images(api_key, raw_dir):
    def api(url, params):
        assert params["key"] == SECRET and params["reviewPublisherSiteFilter"] == "lemonde.fr"
        if params.get("pageToken") == "p2":
            return FakeResponse(200, json_data={"claims": [claim("lemonde.fr", 3)]})
        return FakeResponse(200, json_data={"claims": [claim("lemonde.fr", 1), claim("lemonde.fr", 2)],
                                            "nextPageToken": "p2"})

    http = FakeHttp({
        API_URL: api,
        "https://www.lemonde.fr/verif-1": page_with_og("https://img.lemde.fr/vraie.jpg"),
        "https://www.lemonde.fr/verif-2": page_with_og("https://img.lemde.fr/social-network/default.png"),
        "https://www.lemonde.fr/verif-3": FakeResponse(200, b"<html><head></head></html>"),
        "https://img.lemde.fr/": image_response("JPEG"),
    })
    stats = make_extractor(http, raw_dir, [{"site": "lemonde.fr", "language": "fr"}],
                           generic_image_patterns=["social-network/default"]).run()

    assert (stats.fetched, stats.written, stats.failed) == (3, 3, False)
    assert stats.image_status == {"ok": 1, "image_generique": 1, "og_image_absente": 1}

    row = next(r for r in read_rows(raw_dir) if r["title"] == "Affirmation 1")
    assert row["text"] == "Vérification 1"
    assert row["label_raw"] == "Faux"
    assert row["label_source"] == "fact_checker"
    assert row["source"] == "factcheck_lemonde.fr"
    assert row["extra"]["claimant"] == "Un compte"
    assert row["image_url"] == "https://img.lemde.fr/vraie.jpg"


def test_factcheck_403_site_is_requested_only_once(api_key, raw_dir):
    http = FakeHttp({
        API_URL: FakeResponse(200, json_data={"claims": [claim("afp.com", 1), claim("afp.com", 2)]}),
        "https://www.afp.com/": FakeResponse(403),
    })
    stats = make_extractor(http, raw_dir, [{"site": "afp.com", "language": "fr"}], max_pages=1).run()
    assert stats.image_status == {"page_http_403": 2}
    assert sum(url.startswith("https://www.afp.com/") for url in http.calls) == 1


def test_factcheck_respects_robots_txt(api_key, raw_dir):
    http = FakeHttp({API_URL: FakeResponse(200, json_data={"claims": [claim("site.fr", 1)]})},
                    disallowed={"https://www.site.fr/verif-1"})
    stats = make_extractor(http, raw_dir, [{"site": "site.fr", "language": "fr"}], max_pages=1).run()
    assert stats.image_status == {"interdit_robots": 1}
    assert "https://www.site.fr/verif-1" not in http.calls


def test_factcheck_invalid_key_stops_source_and_hides_key(api_key, raw_dir, caplog):
    error = {"error": {"status": "INVALID_ARGUMENT", "details": [{"reason": "API_KEY_INVALID"}]}}
    http = FakeHttp({API_URL: FakeResponse(400, json_data=error, url=f"{API_URL}?key={SECRET}")})
    publishers = [{"site": "a.fr", "language": "fr"}, {"site": "b.fr", "language": "fr"}]
    stats = make_extractor(http, raw_dir, publishers).run()

    assert stats.failed
    assert len(http.calls) == 1                     # arrêt dès la 1re requête
    assert "API_KEY_INVALID" in caplog.text
    assert SECRET not in caplog.text                # la clé n'apparaît jamais dans les logs


def test_factcheck_publisher_error_does_not_stop_others(api_key, raw_dir, caplog):
    def api(url, params):
        if params["reviewPublisherSiteFilter"] == "casse.fr":
            return FakeResponse(500, url=f"{API_URL}?key={SECRET}")
        return FakeResponse(200, json_data={"claims": [claim("ok.fr", 1)]})

    http = FakeHttp({API_URL: api})
    stats = make_extractor(http, raw_dir, [{"site": "casse.fr", "language": "fr"},
                                           {"site": "ok.fr", "language": "fr"}],
                           fetch_og_image=False, max_pages=1).run()
    assert (stats.written, stats.failed) == (1, False)
    assert SECRET not in caplog.text
