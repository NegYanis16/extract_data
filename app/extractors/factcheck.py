"""Source 2 : Google Fact Check Tools API (vérifications publiées par les fact-checkers).

Méthode :
1. API REST officielle `claims:search`, interrogée fact-checker par fact-checker
   (paramètre reviewPublisherSiteFilter), avec pagination par nextPageToken ;
2. l'API ne fournit pas d'image : on lit la balise <meta property="og:image"> de la page
   de vérification (scraping léger), uniquement si robots.txt l'autorise.

Constats de la phase 1 pris en compte :
- certains sites (AFP, Libération) refusent les robots (HTTP 403) : on respecte ce refus et,
  dès le premier 403, on ne sollicite plus ce domaine pendant l'exécution ;
- claimant / claimDate absents chez plusieurs fact-checkers : champs optionnels ;
- verdicts non standardisés : on garde le texte d'origine dans label_raw.
"""

from collections.abc import Iterator
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

from app.extractors.base import BaseExtractor
from app.helpers.cleaning import to_iso_utc
from app.helpers.config import get_secret
from app.helpers.schema import Publication, make_id


class ApiError(Exception):
    """Erreur bloquante de l'API (clé refusée, quota épuisé…)."""


class FactCheckExtractor(BaseExtractor):
    name = "factcheck"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.api_key = get_secret(self.config["api_key_env"])
        self.blocked_domains: set[str] = set()   # domaines ayant répondu 403 pendant cette exécution

    # ------------------------------------------------------------------ sécurité
    def _redact(self, message: str) -> str:
        """Masque la clé API dans un message d'erreur (requests inclut l'URL complète dans ses erreurs)."""
        return str(message).replace(self.api_key, "***")

    # ------------------------------------------------------------------ CONNEXION
    @staticmethod
    def _error_reason(response: requests.Response) -> str:
        """Extrait la raison d'une erreur Google (ex. 'API_KEY_INVALID'), ou '' si absente."""
        if response.status_code < 400:
            return ""
        try:
            details = response.json().get("error", {}).get("details", [])
            return ",".join(d["reason"] for d in details if "reason" in d)
        except ValueError:      # réponse non JSON
            return ""

    def _search(self, site: str, language: str, page_token: str | None) -> dict:
        """Appelle une page de l'API pour un fact-checker."""
        params = {
            "key": self.api_key,
            "reviewPublisherSiteFilter": site,
            "languageCode": language,
            "pageSize": self.config.get("page_size", 100),
        }
        if self.config.get("max_age_days"):
            params["maxAgeDays"] = self.config["max_age_days"]
        if page_token:
            params["pageToken"] = page_token

        try:
            response = self.http.get(self.config["api_url"], params=params)
        except requests.RequestException as exc:
            # On relance une erreur SANS l'URL (qui contient la clé)
            raise ApiError(f"API injoignable : {self._redact(exc)}") from None

        # Clé invalide ou API non activée : inutile de continuer avec les autres fact-checkers.
        # Google répond 400 + raison "API_KEY_INVALID" pour une clé fausse, 403 si l'API n'est pas activée.
        reason = self._error_reason(response)
        if response.status_code in (401, 403) or "API_KEY" in reason:
            raise ApiError(f"Clé API refusée (HTTP {response.status_code} {reason}) : vérifier .env "
                           f"et l'activation de 'Fact Check Tools API'")
        if response.status_code == 429:
            raise ApiError("Quota de l'API dépassé (HTTP 429) malgré les nouvelles tentatives")
        response.raise_for_status()
        return response.json()

    def fetch(self) -> Iterator[tuple[dict, dict, dict]]:
        """Produit (config_du_fact_checker, claim, claimReview) pour chaque vérification."""
        max_pages = self.config.get("max_pages", 1)
        for publisher in self.config["publishers"]:
            site, language = publisher["site"], publisher["language"]
            page_token, total = None, 0
            for _ in range(max_pages):
                try:
                    data = self._search(site, language, page_token)
                except requests.HTTPError as exc:
                    # Erreur propre à ce fact-checker : on passe au suivant
                    self.logger.error("%s : %s", site, self._redact(exc))
                    break
                claims = data.get("claims", [])
                total += len(claims)
                for claim in claims:
                    for review in claim.get("claimReview", []):
                        # Une affirmation peut avoir été vérifiée par plusieurs fact-checkers :
                        # on ne garde que la vérification du fact-checker demandé
                        if review.get("publisher", {}).get("site", site) == site:
                            yield publisher, claim, review
                page_token = data.get("nextPageToken")
                if not page_token:          # plus de résultats
                    break
            self.logger.info("%s (%s) : %d vérifications", site, language, total)

    # ------------------------------------------------------------------ PARSING
    def parse(self, raw: tuple[dict, dict, dict]) -> Publication | None:
        publisher, claim, review = raw
        review_url = review.get("url")
        if not review_url:
            return None
        site = publisher["site"]

        return Publication(
            id=make_id("factcheck", review_url),
            source=f"factcheck_{site}",
            source_type="api",
            url=review_url,
            domain=site,
            title=claim.get("text"),               # l'affirmation vérifiée
            text=review.get("title"),              # titre de l'article de vérification
            image_url=None,                        # rempli au nettoyage via og:image
            published_at=to_iso_utc(review.get("reviewDate")),
            language=review.get("languageCode") or publisher["language"],
            author=review.get("publisher", {}).get("name"),
            label_raw=review.get("textualRating"),
            label_source="fact_checker",
            extra={
                "claimant": claim.get("claimant"),
                "claim_date": to_iso_utc(claim.get("claimDate")),
                "publisher_name": review.get("publisher", {}).get("name"),
                "publisher_site": review.get("publisher", {}).get("site"),
            },
        )

    # ------------------------------------------------------------------ NETTOYAGE
    def find_og_image(self, page_url: str) -> tuple[str | None, str | None]:
        """Cherche l'image de la page de vérification. Renvoie (url_image, statut_si_échec)."""
        domain = urlparse(page_url).netloc
        if domain in self.blocked_domains:
            return None, "page_http_403"               # déjà refusé : on ne redemande pas
        if not self.http.is_allowed(page_url):
            return None, "interdit_robots"
        try:
            response = self.http.get(page_url)
        except requests.RequestException as exc:
            return None, f"page_erreur_reseau:{type(exc).__name__}"
        if response.status_code == 403:
            self.blocked_domains.add(domain)
            self.logger.warning("%s refuse les robots (HTTP 403) : pas d'image pour ce site", domain)
            return None, "page_http_403"
        if response.status_code != 200:
            return None, f"page_http_{response.status_code}"

        soup = BeautifulSoup(response.text, "lxml")
        tag = (soup.find("meta", property="og:image")
               or soup.find("meta", attrs={"name": "twitter:image"}))
        if tag and tag.get("content"):
            return urljoin(page_url, tag["content"]), None   # urljoin : gère les URL relatives
        return None, "og_image_absente"

    def is_generic_image(self, image_url: str) -> bool:
        """True si l'image est l'image par défaut d'un site (et non celle de l'article).

        Constaté en test : Le Monde et Full Fact utilisent souvent une même image
        "réseaux sociaux" pour toutes leurs pages. Associée au texte, elle serait trompeuse
        pour l'entraînement. Les motifs sont dans config.yaml (generic_image_patterns).
        """
        return any(pattern in image_url for pattern in self.config.get("generic_image_patterns", []))

    def clean(self, publication: Publication) -> Publication:
        if self.config.get("fetch_og_image", True) and publication.url:
            image_url, failure = self.find_og_image(publication.url)
            publication.image_url = image_url
            if failure:
                publication.image_status = failure    # explique pourquoi il n'y a pas d'image
            elif self.is_generic_image(image_url):
                # On garde l'URL (traçabilité) mais on la marque : inutile de la valider
                publication.image_status = "image_generique"
        return super().clean(publication)             # nettoyage commun + validation de l'image
