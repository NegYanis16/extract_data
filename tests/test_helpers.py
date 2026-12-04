"""Tests des modules communs : nettoyage, schéma, stockage, images, client HTTP, configuration."""

import json
import time

import pytest
import requests

from app.helpers.cleaning import clean_text, clean_url, extract_domain, to_iso_utc
from app.helpers.config import ConfigError, get_secret, load_config
from app.helpers.http_client import HttpClient
from app.helpers.images import check_image_url
from app.helpers.schema import Publication, make_id
from app.helpers.storage import JsonlStorage
from tests.conftest import FakeHttp, FakeResponse, image_response


# ---------------------------------------------------------------- cleaning
@pytest.mark.parametrize("raw, expected", [
    ("<p>L&rsquo;AFP  &amp;\n le <b>Monde</b></p>", "L’AFP & le Monde"),
    ("  texte   simple  ", "texte simple"),
    ("", None),
    ("   ", None),
    (None, None),
    (float("nan"), None),
])
def test_clean_text(raw, expected):
    assert clean_text(raw) == expected


@pytest.mark.parametrize("raw, expected", [
    (1560491936.0, "2019-06-14T05:58:56Z"),                 # timestamp (Fakeddit)
    ("2026-10-13T00:00:00Z", "2026-10-13T00:00:00Z"),       # ISO (Fact Check)
    ("2026-10-13T02:00:00+02:00", "2026-10-13T00:00:00Z"),  # conversion de fuseau
    (time.gmtime(0), "1970-01-01T00:00:00Z"),               # struct_time (feedparser)
    ("pas une date", None),
    (None, None),
    (float("nan"), None),
])
def test_to_iso_utc(raw, expected):
    assert to_iso_utc(raw) == expected


def test_clean_url_removes_tracking():
    assert clean_url("https://www.franceinfo.fr/a.html#xtor=RSS-3-[lestitres]") == "https://www.franceinfo.fr/a.html"
    assert clean_url("https://x.com/p?id=3&utm_source=rss") == "https://x.com/p?id=3"
    assert clean_url(None) is None


def test_extract_domain():
    assert extract_domain("https://www.lemonde.fr/a/b") == "lemonde.fr"
    assert extract_domain(None) is None


# ---------------------------------------------------------------- schema
def test_make_id_is_stable_and_short():
    url = "https://www.lemonde.fr/article/tres/long/" + "x" * 100
    assert make_id("rss_lemonde", url) == make_id("rss_lemonde", url)   # même URL -> même id
    assert make_id("rss_lemonde", url) != make_id("rss_lemonde", url + "y")
    assert make_id("fakeddit", "c0gl7r") == "fakeddit_c0gl7r"            # id court conservé


def test_publication_validity():
    base = dict(id="x", source="s", source_type="rss", url=None, domain=None)
    assert Publication(**base, title="titre").is_valid()
    assert Publication(**base, title=None, text="texte").is_valid()
    assert not Publication(**base, title=None, text=None).is_valid()


def test_publication_to_dict_has_image_flag():
    pub = Publication(id="x", source="s", source_type="rss", url=None, domain=None,
                      title="t", image_url="https://img/a.jpg")
    data = pub.to_dict()
    assert data["has_image"] is True
    assert data["collected_at"].endswith("Z")


# ---------------------------------------------------------------- storage
def _pub(pub_id):
    return Publication(id=pub_id, source="test", source_type="rss", url=None, domain=None, title="é")


def test_storage_deduplicates_within_and_across_runs(raw_dir):
    storage = JsonlStorage(raw_dir, "test")
    assert storage.save([_pub("a"), _pub("b"), _pub("a")]) == (2, 1)
    # nouvelle instance = nouvelle exécution : relit les ids déjà enregistrés
    assert JsonlStorage(raw_dir, "test").save([_pub("a"), _pub("c")]) == (1, 1)


def test_storage_keeps_accents_and_ignores_corrupted_lines(raw_dir):
    storage = JsonlStorage(raw_dir, "test")
    storage.save([_pub("a")])
    content = storage.today_file.read_text(encoding="utf-8")
    assert '"title": "é"' in content                   # ensure_ascii=False
    with storage.today_file.open("a", encoding="utf-8") as f:
        f.write("{ligne corrompue\n")
    assert JsonlStorage(raw_dir, "test").known_ids == {"a"}


# ---------------------------------------------------------------- images
def test_check_image_ok():
    http = FakeHttp({"https://img/": image_response("PNG")})
    check = check_image_url(http, "https://img/a.png")
    assert (check.status, check.format, check.width, check.height) == ("ok", "PNG", 64, 32)


@pytest.mark.parametrize("answer, expected", [
    (FakeResponse(404), "http_404"),
    (FakeResponse(200, b"<html>", {"Content-Type": "text/html"}), "pas_une_image"),
    (FakeResponse(200, b"pas une image", {"Content-Type": "image/jpeg"}), "illisible:UnidentifiedImageError"),
    (requests.exceptions.Timeout(), "timeout"),
    (requests.exceptions.ConnectionError(), "erreur_reseau:ConnectionError"),
])
def test_check_image_failures(answer, expected):
    http = FakeHttp({"https://img/": answer})
    assert check_image_url(http, "https://img/a.jpg").status == expected


def test_check_image_detects_imgur_removed_redirect():
    removed = image_response("PNG")
    removed.url, removed.history = "https://i.imgur.com/removed.png", [FakeResponse(302)]
    http = FakeHttp({"https://i.imgur.com/": removed})
    assert check_image_url(http, "https://i.imgur.com/abc.jpg").status == "image_supprimee"


@pytest.mark.parametrize("url", [None, "", "pas-une-url", float("nan")])
def test_check_image_missing_url(url):
    assert check_image_url(FakeHttp(), url).status == "url_absente"


# ---------------------------------------------------------------- http_client
def test_domain_pause_matches_by_suffix():
    http = HttpClient("test-agent", pause_between_requests=1.0, domain_pauses={"redd.it": 0.2})
    assert http._pause_for("preview.redd.it") == 0.2
    assert http._pause_for("redd.it") == 0.2
    assert http._pause_for("notredd.it") == 1.0     # suffixe de domaine, pas de chaîne
    assert http._pause_for("www.lemonde.fr") == 1.0


def test_robots_txt_is_respected_and_cached(monkeypatch):
    http = HttpClient("CheckItAI-test", pause_between_requests=0)
    robots = FakeResponse(200, b"User-agent: *\nDisallow: /prive/\n")
    calls = []
    monkeypatch.setattr(http, "get", lambda url, **kw: calls.append(url) or robots)
    assert http.is_allowed("https://site.fr/public/page")
    assert not http.is_allowed("https://site.fr/prive/page")
    assert calls == ["https://site.fr/robots.txt"]          # téléchargé une seule fois


def test_robots_txt_missing_means_allowed(monkeypatch):
    http = HttpClient("CheckItAI-test", pause_between_requests=0)
    monkeypatch.setattr(http, "get", lambda url, **kw: FakeResponse(404))
    assert http.is_allowed("https://site.fr/nimporte")


# ---------------------------------------------------------------- config
def test_load_config_missing_file():
    with pytest.raises(ConfigError):
        load_config("fichier_absent.yaml")


def test_project_config_is_valid():
    config = load_config()
    assert {"general", "paths", "logging", "sources"} <= config.keys()
    assert {"fakeddit", "factcheck", "rss"} <= config["sources"].keys()


def test_get_secret_missing(monkeypatch):
    monkeypatch.delenv("VARIABLE_DE_TEST", raising=False)
    with pytest.raises(ConfigError, match="VARIABLE_DE_TEST"):
        get_secret("VARIABLE_DE_TEST")
