"""Fonctions de nettoyage communes (texte, dates, URL).

Le nettoyage à l'extraction reste LÉGER : on rend les champs propres et homogènes
(texte sans HTML, dates en UTC ISO 8601) mais on ne transforme pas le sens des données.
Les transformations lourdes (normalisation des labels, filtrage) relèvent de l'étape suivante.
"""

import html
import re
import time
from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlparse, urlsplit, urlunsplit

from bs4 import BeautifulSoup

_MULTI_SPACES = re.compile(r"\s+")


def clean_text(value) -> str | None:
    """Supprime les balises HTML, décode les entités (&amp;…) et normalise les espaces.

    Renvoie None si le texte est vide après nettoyage (champ manquant explicite).
    """
    if value is None or (isinstance(value, float) and value != value):  # None ou NaN (pandas)
        return None
    text = str(value)
    if "<" in text and ">" in text:
        text = BeautifulSoup(text, "lxml").get_text(" ")
    text = html.unescape(text)
    text = _MULTI_SPACES.sub(" ", text).strip()
    return text or None


def to_iso_utc(value) -> str | None:
    """Convertit une date (timestamp, struct_time, chaîne ISO) en chaîne ISO 8601 UTC.

    Exemples : 1560491936.0 -> "2019-06-14T05:58:56Z"
               "2026-10-13T00:00:00Z" -> "2026-10-13T00:00:00Z"
    Renvoie None si la date est absente ou illisible.
    """
    if value is None or value == "":
        return None
    try:
        if isinstance(value, time.struct_time):                 # format renvoyé par feedparser
            dt = datetime(*value[:6], tzinfo=timezone.utc)
        elif isinstance(value, (int, float)):                   # timestamp Unix (Fakeddit)
            if value != value:                                  # NaN
                return None
            dt = datetime.fromtimestamp(value, tz=timezone.utc)
        else:                                                   # chaîne ISO (API Fact Check)
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, TypeError, OverflowError):
        return None


def now_iso_utc() -> str:
    """Date et heure actuelles en ISO 8601 UTC (champ collected_at)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


_TRACKING_PARAMS = ("utm_", "xtor", "at_", "fbclid", "gclid")


def clean_url(url: str | None) -> str | None:
    """Retire d'une URL les paramètres de suivi publicitaire (utm_*, xtor…) et l'ancre #.

    Exemple : ".../article.html#xtor=RSS-3-[lestitres]" -> ".../article.html"
    """
    if not url:
        return None
    parts = urlsplit(url.strip())
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
             if not k.lower().startswith(_TRACKING_PARAMS)]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))


def extract_domain(url: str | None) -> str | None:
    """Renvoie le nom de domaine sans 'www.' (ex. 'https://www.lemonde.fr/x' -> 'lemonde.fr')."""
    if not url:
        return None
    netloc = urlparse(url).netloc.lower()
    return netloc.removeprefix("www.") or None
