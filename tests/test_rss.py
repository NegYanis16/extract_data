"""Tests de l'extracteur RSS, avec des flux XML reproduisant les 3 formats réels constatés."""

import json

import feedparser
import pytest
import requests

from app.extractors.rss import RssExtractor, rss_image_url
from tests.conftest import GENERAL_CONFIG, FakeHttp, FakeResponse, image_response

RSS_HEADER = ('<?xml version="1.0" encoding="UTF-8"?><rss version="2.0" '
              'xmlns:media="http://search.yahoo.com/mrss/"><channel><title>Test</title>')
RSS_FOOTER = "</channel></rss>"


def make_feed(*items: str) -> bytes:
    return (RSS_HEADER + "".join(items) + RSS_FOOTER).encode("utf-8")


ITEM_MEDIA_CONTENT = """<item><title>Article Le Monde</title><link>https://www.lemonde.fr/a1</link>
  <guid>https://www.lemonde.fr/a1</guid><description>&lt;p&gt;Chapô &amp;amp; détails&lt;/p&gt;</description>
  <pubDate>Fri, 06 Nov 2026 06:00:27 +0100</pubDate>
  <media:content url="https://img.lemde.fr/a1.jpg" width="644" height="322"/></item>"""
ITEM_ENCLOSURE = """<item><title>Article franceinfo</title>
  <link>https://www.franceinfo.fr/a2.html#xtor=RSS-3-[lestitres]</link>
  <enclosure url="https://www.franceinfo.fr/pictures/a2.jpg" type="image/jpeg" length="1"/></item>"""
ITEM_THUMBNAIL = """<item><title>BBC article</title><link>https://www.bbc.co.uk/news/a3</link>
  <media:thumbnail url="https://ichef.bbci.co.uk/a3.jpg" width="240" height="134"/></item>"""
ITEM_NO_IMAGE = "<item><title>Sans image</title><link>https://x.fr/a4</link></item>"


@pytest.mark.parametrize("item, expected", [
    (ITEM_MEDIA_CONTENT, "https://img.lemde.fr/a1.jpg"),
    (ITEM_ENCLOSURE, "https://www.franceinfo.fr/pictures/a2.jpg"),
    (ITEM_THUMBNAIL, "https://ichef.bbci.co.uk/a3.jpg"),
    (ITEM_NO_IMAGE, None),
])
def test_rss_image_url_handles_the_three_formats(item, expected):
    entry = feedparser.parse(make_feed(item)).entries[0]
    assert rss_image_url(entry) == expected


def make_extractor(http, raw_dir, feeds):
    return RssExtractor({"feeds": feeds}, GENERAL_CONFIG, http, raw_dir)


def read_rows(raw_dir):
    return [json.loads(line) for f in (raw_dir / "rss").glob("*.jsonl")
            for line in f.read_text(encoding="utf-8").splitlines()]


def test_rss_extraction_end_to_end(raw_dir):
    http = FakeHttp({
        "https://flux/": FakeResponse(200, make_feed(ITEM_MEDIA_CONTENT, ITEM_ENCLOSURE, ITEM_NO_IMAGE)),
        "https://img.lemde.fr/": image_response("JPEG"),
        "https://www.franceinfo.fr/pictures/": FakeResponse(404),
    })
    stats = make_extractor(http, raw_dir, [{"name": "test", "url": "https://flux/", "language": "fr"}]).run()

    assert (stats.fetched, stats.written, stats.errors, stats.failed) == (3, 3, 0, False)
    assert stats.image_status == {"ok": 1, "http_404": 1, "url_absente": 1}

    rows = {r["title"]: r for r in read_rows(raw_dir)}
    lemonde = rows["Article Le Monde"]
    assert lemonde["text"] == "Chapô & détails"                 # HTML nettoyé
    assert lemonde["published_at"] == "2026-11-06T05:00:27Z"    # converti en UTC
    assert lemonde["language"] == "fr"                          # langue issue de la config
    assert lemonde["domain"] == "lemonde.fr"
    assert lemonde["image_format"] == "JPEG"
    assert rows["Article franceinfo"]["url"] == "https://www.franceinfo.fr/a2.html"  # tracking retiré


def test_rss_second_run_does_not_duplicate_nor_recheck_images(raw_dir):
    routes = {"https://flux/": FakeResponse(200, make_feed(ITEM_MEDIA_CONTENT)),
              "https://img.lemde.fr/": image_response("JPEG")}
    feeds = [{"name": "test", "url": "https://flux/", "language": "fr"}]
    make_extractor(FakeHttp(routes), raw_dir, feeds).run()

    http2 = FakeHttp(routes)
    stats = make_extractor(http2, raw_dir, feeds).run()
    assert (stats.written, stats.already_known) == (0, 1)
    assert not any("img.lemde.fr" in url for url in http2.calls)   # image non revalidée


def test_rss_broken_feed_does_not_stop_other_feeds(raw_dir):
    http = FakeHttp({
        "https://casse/": requests.exceptions.ConnectionError("injoignable"),
        "https://erreur/": FakeResponse(500),
        "https://ok/": FakeResponse(200, make_feed(ITEM_NO_IMAGE)),
    })
    feeds = [{"name": "casse", "url": "https://casse/", "language": "fr"},
             {"name": "erreur", "url": "https://erreur/", "language": "fr"},
             {"name": "ok", "url": "https://ok/", "language": "fr"}]
    stats = make_extractor(http, raw_dir, feeds).run()
    assert (stats.written, stats.failed) == (1, False)


def test_rss_max_items(raw_dir):
    http = FakeHttp({"https://flux/": FakeResponse(200, make_feed(ITEM_NO_IMAGE, ITEM_THUMBNAIL))})
    extractor = RssExtractor({"feeds": [{"name": "t", "url": "https://flux/", "language": "en"}]},
                             {"check_images": False}, http, raw_dir, max_items=1)
    assert extractor.run().written == 1
