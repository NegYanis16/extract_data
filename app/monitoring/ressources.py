"""Mesure des ressources consommées par une tâche (KPI de COÛT et de RAPIDITÉ).

Usage :
    with MesureRessources() as mesure:
        ... travail de la tâche ...
    mesure.resultat()  ->  {"duree_s": 12.3, "cpu_s": 8.1, "memoire_max_mo": 310.5,
                            "requetes_http": 1004, "mo_telecharges": 152.4}

Ce qui est mesuré, et pourquoi c'est fiable dans Airflow : chaque tâche s'exécute dans son PROPRE
processus ; les compteurs du processus correspondent donc exactement à la tâche.
- duree_s        : temps réel écoulé (horloge monotone, insensible aux changements d'heure) ;
- cpu_s          : temps de calcul réellement consommé par le processus (time.process_time).
                   Une tâche qui attend le réseau dure longtemps mais consomme peu de CPU ;
- memoire_max_mo : pic de mémoire du processus (resource.getrusage, Linux uniquement :
                   None sous Windows, où le module `resource` n'existe pas) ;
- requetes_http / mo_telecharges : compteurs du client HTTP commun (app/helpers/http_client.py).
"""

import sys
import time

from app.helpers import http_client

try:
    import resource          # module standard, absent sous Windows
except ImportError:          # pragma: no cover - dépend du système
    resource = None


def memoire_max_mo() -> float | None:
    """Pic de mémoire du processus depuis son démarrage, en Mo (None si non mesurable)."""
    if resource is None:
        return None
    pic = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # ru_maxrss est en kilo-octets sous Linux, mais en OCTETS sous macOS
    return round(pic / (1024 * 1024) if sys.platform == "darwin" else pic / 1024, 1)


class MesureRessources:
    def __enter__(self) -> "MesureRessources":
        self._debut = time.monotonic()
        self._cpu_debut = time.process_time()
        self._http_debut = dict(http_client.COMPTEURS)
        self._resultat: dict | None = None
        return self

    def __exit__(self, *exc) -> bool:
        octets = http_client.COMPTEURS["octets_recus"] - self._http_debut["octets_recus"]
        self._resultat = {
            "duree_s": round(time.monotonic() - self._debut, 2),
            "cpu_s": round(time.process_time() - self._cpu_debut, 2),
            "memoire_max_mo": memoire_max_mo(),
            "requetes_http": http_client.COMPTEURS["requetes"] - self._http_debut["requetes"],
            "mo_telecharges": round(octets / (1024 * 1024), 2),
        }
        return False             # une exception de la tâche n'est jamais masquée

    def resultat(self) -> dict:
        if self._resultat is None:
            raise RuntimeError("La mesure n'est pas terminée (à lire après le bloc with).")
        return self._resultat
