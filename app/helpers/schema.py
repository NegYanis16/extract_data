"""Structure commune d'une publication, quelle que soit la source.

C'est le "contrat" entre l'extraction et les étapes suivantes : chaque extracteur
convertit ses données vers ce format, et tout le reste du pipeline ne connaît que lui.
Les champs reprennent le schéma minimal défini dans le rapport de l'étape 1.
"""

import hashlib
from dataclasses import asdict, dataclass, field

from app.helpers.cleaning import now_iso_utc


@dataclass
class Publication:
    # --- Identification et traçabilité ---
    id: str                              # identifiant unique : "<source>_<identifiant d'origine>"
    source: str                          # ex. "fakeddit", "factcheck_lemonde.fr", "rss_lemonde"
    source_type: str                     # "dataset", "api" ou "rss"
    url: str | None                      # lien vers la publication d'origine
    domain: str | None                   # nom de domaine (signal de fiabilité)

    # --- Contenu multimodal ---
    title: str | None                    # titre ou affirmation
    text: str | None = None              # corps, résumé ou chapô
    image_url: str | None = None         # image associée À CETTE publication
    image_status: str | None = None      # résultat de la validation ("ok", "http_404"…) ; None = non vérifié
    image_format: str | None = None
    image_width: int | None = None
    image_height: int | None = None

    # --- Métadonnées ---
    published_at: str | None = None      # ISO 8601 UTC
    language: str | None = None          # code ISO 639-1 ("fr", "en")
    author: str | None = None

    # --- Label (tel que fourni par la source, sans normalisation) ---
    label_raw: str | None = None         # ex. "Faux", "Mostly False", "0"
    label_source: str = "none"           # "fact_checker", "distant_supervision" ou "none"

    # --- Champs propres à une source (subreddit, claimant, labels 3/6 classes…) ---
    extra: dict = field(default_factory=dict)

    collected_at: str = field(default_factory=now_iso_utc)

    # ------------------------------------------------------------------
    def is_valid(self) -> bool:
        """Une publication est conservée si elle a un identifiant et au moins un texte."""
        return bool(self.id) and bool(self.title or self.text)

    @property
    def has_image(self) -> bool:
        return bool(self.image_url)

    def to_dict(self) -> dict:
        data = asdict(self)
        data["has_image"] = self.has_image
        return data


def make_id(source: str, original_id: str) -> str:
    """Construit un identifiant stable.

    Si l'identifiant d'origine est court (ex. id Reddit "c0gl7r"), on le garde tel quel.
    Si c'est une URL (RSS, Fact Check), on en prend une empreinte SHA-1 courte :
    la même URL donne toujours le même id, ce qui permet le dédoublonnage.
    """
    original_id = str(original_id)
    if len(original_id) > 40 or "/" in original_id:
        original_id = hashlib.sha1(original_id.encode("utf-8")).hexdigest()[:16]
    return f"{source}_{original_id}"
