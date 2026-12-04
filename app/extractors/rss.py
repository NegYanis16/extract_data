"""Source 3 : flux RSS de médias officiels (Le Monde, franceinfo, BBC…).

Méthode : téléchargement du flux avec le client HTTP commun, puis lecture du XML avec feedparser.
Aucun scraping : le flux RSS est un canal de diffusion officiel prévu pour être lu par des programmes.

Particularité constatée en phase 1 : chaque média déclare l'image différemment
(<media:content>, <enclosure>, <media:thumbnail>) -> voir rss_image_url().
"""

from collections.abc import Iterator

import feedparser

from app.extractors.base import BaseExtractor
from app.helpers.cleaning import to_iso_utc
from app.helpers.schema import Publication, make_id


def rss_image_url(entry) -> str | None:
    """Renvoie l'URL de l'image d'un article RSS, quelle que soit la balise utilisée."""
    for media in entry.get("media_content", []):            # <media:content url=…>   (Le Monde)
        if media.get("url") and media.get("medium", "image") == "image":
            return media["url"]
    for enclosure in entry.get("enclosures", []):           # <enclosure type="image/…"> (franceinfo)
        if enclosure.get("type", "").startswith("image/") and enclosure.get("href"):
            return enclosure["href"]
    for thumbnail in entry.get("media_thumbnail", []):      # <media:thumbnail url=…> (BBC)
        if thumbnail.get("url"):
            return thumbnail["url"]
    return None


class RssExtractor(BaseExtractor):
    name = "rss"

    def fetch(self) -> Iterator[tuple[dict, dict, object]]:
        """Parcourt chaque flux de la configuration et produit (config_du_flux, infos_du_flux, article)."""
        for feed_config in self.config["feeds"]:
            feed_name, url = feed_config["name"], feed_config["url"]
            try:
                response = self.http.get(url)
            except Exception as exc:
                # Un flux injoignable ne doit pas empêcher la lecture des autres
                self.logger.error("Flux %s injoignable : %s", feed_name, exc)
                continue
            if response.status_code != 200:
                self.logger.error("Flux %s : HTTP %s", feed_name, response.status_code)
                continue

            feed = feedparser.parse(response.content)
            if feed.bozo:  # feedparser signale un XML mal formé mais lit souvent quand même
                self.logger.warning("Flux %s : XML imparfait (%s)", feed_name, feed.bozo_exception)
            self.logger.info("Flux %s : %d articles", feed_name, len(feed.entries))

            for entry in feed.entries:
                yield feed_config, feed.feed, entry

    def parse(self, raw: tuple[dict, dict, object]) -> Publication | None:
        feed_config, feed_info, entry = raw
        link = entry.get("link")
        original_id = entry.get("id") or link       # <guid> du flux, sinon l'URL
        if not original_id:
            return None

        source = f"rss_{feed_config['name']}"
        # La langue de la config est prioritaire (franceinfo ne la déclare pas dans son flux)
        language = feed_config.get("language") or (feed_info.get("language") or "")[:2] or None

        return Publication(
            id=make_id(source, original_id),
            source=source,
            source_type="rss",
            url=link,
            domain=None,                              # déduit de l'URL lors du nettoyage
            title=entry.get("title"),
            text=entry.get("summary"),
            image_url=rss_image_url(entry),
            published_at=to_iso_utc(entry.get("published_parsed") or entry.get("updated_parsed")),
            language=language,
            author=entry.get("author"),
            label_raw=None,
            label_source="none",                      # flux d'actualité : pas de label vrai/faux
            extra={
                "feed": feed_config["name"],
                "feed_title": feed_info.get("title"),
                "guid": entry.get("id"),
                "image_credit": (entry.get("media_credit") or [{}])[0].get("content"),
            },
        )
