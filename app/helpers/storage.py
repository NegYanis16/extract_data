"""Sauvegarde des publications au format JSON Lines (.jsonl).

Format choisi à l'étape 1 : une publication = une ligne JSON.
- écriture incrémentale (on ajoute des lignes sans relire tout le fichier) ;
- un fichier corrompu en fin de ligne n'abîme pas les lignes précédentes ;
- lisible directement par pandas : pd.read_json(chemin, lines=True).

Organisation : data/raw/<source>/<AAAA-MM-JJ>.jsonl

Dédoublonnage : avant d'écrire, on charge les identifiants déjà enregistrés pour
cette source (tous les fichiers) ; une publication déjà vue n'est pas réécrite.
Relancer le script plusieurs fois ne crée donc pas de doublons.
"""

import json
from datetime import datetime, timezone
from pathlib import Path

from app.helpers.logger import get_logger
from app.helpers.schema import Publication

logger = get_logger(__name__)


class JsonlStorage:
    def __init__(self, raw_dir: Path, source: str):
        self.directory = raw_dir / source
        self.directory.mkdir(parents=True, exist_ok=True)
        self.known_ids = self._load_known_ids()

    def _load_known_ids(self) -> set[str]:
        """Lit les identifiants de toutes les publications déjà sauvegardées pour cette source."""
        ids = set()
        for file in self.directory.glob("*.jsonl"):
            with file.open(encoding="utf-8") as f:
                for line_number, line in enumerate(f, start=1):
                    try:
                        ids.add(json.loads(line)["id"])
                    except (json.JSONDecodeError, KeyError):
                        logger.warning("Ligne illisible ignorée : %s:%d", file.name, line_number)
        return ids

    @property
    def today_file(self) -> Path:
        return self.directory / f"{datetime.now(timezone.utc):%Y-%m-%d}.jsonl"

    def is_known(self, publication_id: str) -> bool:
        return publication_id in self.known_ids

    def save(self, publications: list[Publication]) -> tuple[int, int]:
        """Ajoute les nouvelles publications au fichier du jour.

        Renvoie (nombre écrites, nombre ignorées car déjà présentes).
        """
        written, skipped = 0, 0
        with self.today_file.open("a", encoding="utf-8") as f:
            for publication in publications:
                if publication.id in self.known_ids:
                    skipped += 1
                    continue
                # ensure_ascii=False : les accents restent lisibles dans le fichier
                f.write(json.dumps(publication.to_dict(), ensure_ascii=False) + "\n")
                self.known_ids.add(publication.id)
                written += 1
        return written, skipped
