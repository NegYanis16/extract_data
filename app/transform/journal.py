"""Journal des transformations : trace de CHAQUE étape du pipeline.

Pour chaque étape on enregistre :
- le nombre de lignes en entrée et en sortie ;
- les lignes supprimées, avec leur raison (aucune suppression silencieuse) ;
- des détails chiffrés libres (ex. répartition des labels, verdicts non reconnus).

Chaque étape est écrite immédiatement dans le log, et l'ensemble est exporté
en fin de pipeline dans un rapport JSON (traçabilité, futur tableau de bord des KPI).
"""

import time
from dataclasses import asdict, dataclass, field

from app.helpers.logger import get_logger

logger = get_logger("transform.journal")


@dataclass
class Etape:
    nom: str
    lignes_entree: int
    lignes_sortie: int
    suppressions: dict = field(default_factory=dict)   # raison -> nombre de lignes supprimées
    details: dict = field(default_factory=dict)        # informations chiffrées libres
    duree_s: float = 0.0


class JournalTransformation:
    def __init__(self):
        self.etapes: list[Etape] = []
        self._debut_etape = time.monotonic()

    def demarre_etape(self) -> None:
        """À appeler au début d'une étape pour mesurer sa durée."""
        self._debut_etape = time.monotonic()

    def enregistre(self, nom: str, lignes_entree: int, lignes_sortie: int,
                   suppressions: dict | None = None, details: dict | None = None) -> Etape:
        """Enregistre une étape terminée et l'écrit dans le log."""
        etape = Etape(
            nom=nom,
            lignes_entree=lignes_entree,
            lignes_sortie=lignes_sortie,
            suppressions={k: int(v) for k, v in (suppressions or {}).items() if v},
            details=details or {},
            duree_s=round(time.monotonic() - self._debut_etape, 2),
        )
        self.etapes.append(etape)

        message = f"[{nom}] {lignes_entree} -> {lignes_sortie} lignes"
        if etape.suppressions:
            message += " | supprimées : " + ", ".join(f"{k}={v}" for k, v in etape.suppressions.items())
        logger.info(message)
        for cle, valeur in etape.details.items():
            logger.info("[%s]   %s : %s", nom, cle, valeur)
        return etape

    def to_dict(self) -> list[dict]:
        return [asdict(e) for e in self.etapes]
