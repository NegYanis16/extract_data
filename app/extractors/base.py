"""Classe mère de tous les extracteurs.

Chaque source suit le même déroulé, découpé en 4 fonctions (recommandation du sujet) :

    fetch()  -> CONNEXION : récupère les éléments bruts (requête API, lecture de flux, de fichier)
    parse()  -> PARSING   : convertit un élément brut en Publication
    clean()  -> NETTOYAGE : texte propre, domaine, validation du lien d'image
    save()   -> SAUVEGARDE: écriture JSONL avec dédoublonnage

`run()` enchaîne ces étapes, gère les erreurs et produit des statistiques.
Une sous-classe n'a qu'à écrire fetch() et parse() : tout le reste est commun.
"""

import time
from abc import ABC, abstractmethod
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from app.helpers.cleaning import clean_text, clean_url, extract_domain
from app.helpers.http_client import HttpClient
from app.helpers.images import check_image_url
from app.helpers.logger import get_logger
from app.helpers.schema import Publication
from app.helpers.storage import JsonlStorage


@dataclass
class ExtractionStats:
    """Bilan d'une exécution, affiché en fin de traitement (et réutilisé plus tard pour les KPI)."""
    source: str
    fetched: int = 0          # éléments bruts récupérés
    already_known: int = 0    # déjà présents dans les fichiers (non retraités)
    invalid: int = 0          # rejetés (ni titre ni texte)
    errors: int = 0           # éléments ayant provoqué une erreur
    written: int = 0          # nouvelles publications sauvegardées
    image_status: Counter = field(default_factory=Counter)  # ex. {"ok": 95, "http_404": 3}
    failed: bool = False      # True si la source entière a échoué
    duration_s: float = 0.0

    def summary(self) -> str:
        images = ", ".join(f"{k}={v}" for k, v in self.image_status.most_common()) or "-"
        return (f"[{self.source}] récupérés={self.fetched} | nouveaux={self.written} | "
                f"déjà connus={self.already_known} | invalides={self.invalid} | erreurs={self.errors} | "
                f"images: {images} | {self.duration_s:.1f}s" + (" | ÉCHEC" if self.failed else ""))


class BaseExtractor(ABC):
    #: nom de la source, utilisé pour le dossier de sortie data/raw/<name>/
    name: str = "base"

    def __init__(self, source_config: dict, general_config: dict, http: HttpClient, raw_dir: Path,
                 max_items: int | None = None):
        self.config = source_config
        self.max_items = max_items      # limite optionnelle d'éléments traités (option --limit)
        self.check_images = general_config.get("check_images", True)
        self.http = http
        self.storage = JsonlStorage(raw_dir, self.name)
        self.logger = get_logger(f"extractor.{self.name}")
        self.batch_size = 50   # sauvegarde par lots : une interruption ne perd qu'un lot au maximum

    # ------------------------------------------------------------------ à implémenter
    @abstractmethod
    def fetch(self) -> Iterator[Any]:
        """CONNEXION : produit les éléments bruts un par un (générateur)."""

    @abstractmethod
    def parse(self, raw: Any) -> Publication | None:
        """PARSING : convertit un élément brut en Publication (None pour l'ignorer)."""

    # ------------------------------------------------------------------ commun
    def clean(self, publication: Publication) -> Publication:
        """NETTOYAGE : homogénéise les champs et valide le lien d'image."""
        publication.title = clean_text(publication.title)
        publication.text = clean_text(publication.text)
        publication.author = clean_text(publication.author)
        publication.url = clean_url(publication.url)
        if not publication.domain:
            publication.domain = extract_domain(publication.url)

        if publication.image_url and self.check_images and publication.image_status is None:
            check = check_image_url(self.http, publication.image_url)
            publication.image_status = check.status
            publication.image_format = check.format
            publication.image_width = check.width
            publication.image_height = check.height
        elif not publication.image_url and publication.image_status is None:
            publication.image_status = "url_absente"
        return publication

    def save(self, publications: list[Publication], stats: ExtractionStats) -> None:
        """SAUVEGARDE : écrit un lot de publications."""
        if not publications:
            return
        written, duplicates = self.storage.save(publications)
        stats.written += written
        stats.already_known += duplicates

    def run(self) -> ExtractionStats:
        """Enchaîne fetch -> parse -> clean -> save, sans jamais s'arrêter sur une erreur isolée."""
        stats = ExtractionStats(source=self.name)
        start = time.monotonic()
        batch: list[Publication] = []
        self.logger.info("Début de l'extraction")

        try:
            for raw in self.fetch():
                if self.max_items is not None and stats.fetched >= self.max_items:
                    self.logger.info("Limite de %d éléments atteinte", self.max_items)
                    break
                stats.fetched += 1
                try:
                    publication = self.parse(raw)
                    if publication is None:
                        stats.invalid += 1
                        continue
                    # Déjà sauvegardée lors d'une exécution précédente : on évite
                    # de revalider son image (économie de requêtes)
                    if self.storage.is_known(publication.id):
                        stats.already_known += 1
                        continue
                    publication = self.clean(publication)
                    if not publication.is_valid():
                        stats.invalid += 1
                        continue
                    stats.image_status[publication.image_status] += 1
                    batch.append(publication)
                except Exception:
                    # Une erreur sur un élément ne doit pas arrêter toute la source
                    stats.errors += 1
                    self.logger.exception("Erreur sur un élément, ignoré")

                if len(batch) >= self.batch_size:
                    self.save(batch, stats)
                    batch = []
        except Exception:
            # Erreur bloquante (connexion impossible, fichier absent…) : la source est en échec,
            # mais ce qui a déjà été extrait est conservé (sauvegarde ci-dessous)
            stats.failed = True
            self.logger.exception("Échec de la source")
        finally:
            self.save(batch, stats)
            stats.duration_s = time.monotonic() - start
            self.logger.info(stats.summary())
        return stats
