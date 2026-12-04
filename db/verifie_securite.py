"""Vérification automatique de la sécurité et des contraintes de la base CheckIt.

Chaque test tente une action et vérifie qu'elle est AUTORISÉE ou REFUSÉE comme prévu.
Aucune donnée n'est conservée : chaque test s'exécute dans une transaction annulée (ROLLBACK).

Exécution (depuis la racine du projet, stack démarrée), dans le conteneur Airflow qui a psycopg2 :
    PowerShell :
        Get-Content .env | Where-Object { $_ -match '^CHECKIT_' } | ForEach-Object {
            $k, $v = $_ -split '=', 2; Set-Item "env:$k" $v }
        Get-Content db/verifie_securite.py | docker compose exec -T -e CHECKIT_ETL_PASSWORD `
            -e CHECKIT_ML_PASSWORD airflow-scheduler python -

Code de sortie : 0 si tous les tests passent, 1 sinon.
"""

import os
import sys

import psycopg2

HOTE, BASE = "postgres-checkit", "checkit"
ROLES = {
    "etl_writer": os.environ["CHECKIT_ETL_PASSWORD"],
    "ml_reader": os.environ["CHECKIT_ML_PASSWORD"],
}


def connexion(role: str, mot_de_passe: str | None = None):
    return psycopg2.connect(host=HOTE, dbname=BASE, user=role,
                            password=mot_de_passe or ROLES[role], connect_timeout=5)


def essaie(role: str, sql: str, params=None) -> tuple[bool, str]:
    """Exécute la requête avec le rôle donné puis annule tout. Renvoie (autorisé, message)."""
    conn = connexion(role)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
        return True, "autorisé"
    except psycopg2.Error as exc:
        return False, exc.pgerror.splitlines()[0] if exc.pgerror else str(exc)
    finally:
        conn.rollback()     # rien n'est jamais conservé
        conn.close()


# Insertion minimale valide, réutilisée comme préfixe de plusieurs tests.
# ON CONFLICT DO NOTHING : la base peut déjà contenir ces références (ex. la source « rss »
# après un run du DAG) ; sans cela, un test serait refusé pour une AUTRE raison que celle testée.
CONTEXTE = """
    INSERT INTO source_donnees VALUES ('test_src', 'api', 'test') ON CONFLICT DO NOTHING;
    INSERT INTO editeur VALUES ('test_ed', 'media') ON CONFLICT DO NOTHING;
    INSERT INTO chargement (run_id) VALUES ('test_run');
"""
PUBLICATION = CONTEXTE + """
    INSERT INTO publication (id, source, editeur, chargement_id, url, domaine, titre, texte_modele,
        langue, date_publication, annee_publication, date_collecte, nb_mots_titre,
        nb_caracteres_titre, part_majuscules_titre, titre_court, est_multimodale, usage)
    VALUES ('test_1', 'test_src', 'test_ed', (SELECT id FROM chargement WHERE run_id = 'test_run'),
        'https://exemple.test/1', 'exemple.test', 'Titre', 'Titre', 'fr', now(), 2026, now(),
        1, 5, 20, true, false, 'exclu');
"""

# (description, rôle, requête, paramètres, doit être autorisé ?[, extrait attendu du message de refus])
TESTS = [
    # --- Moindre privilège : etl_writer
    ("etl_writer insère une publication", "etl_writer", PUBLICATION, None, True),
    ("etl_writer chiffre une donnée (pgp_sym_encrypt)", "etl_writer",
     "SELECT pgp_sym_encrypt('pseudo', 'cle')", None, True),
    ("etl_writer NE PEUT PAS déchiffrer (pgp_sym_decrypt)", "etl_writer",
     "SELECT pgp_sym_decrypt(pgp_sym_encrypt('pseudo', 'cle'), 'cle')", None, False,
     "permission denied for function pgp_sym_decrypt"),
    ("etl_writer NE PEUT PAS supprimer (DELETE)", "etl_writer", "DELETE FROM publication", None, False,
     "permission denied"),
    ("etl_writer NE PEUT PAS détruire une table (DROP)", "etl_writer", "DROP TABLE verdict", None, False,
     "must be owner"),
    ("etl_writer NE PEUT PAS créer de table", "etl_writer", "CREATE TABLE pirate (x int)", None, False,
     "permission denied for schema"),
    # --- Moindre privilège : ml_reader
    ("ml_reader lit la vue dataset_entrainement", "ml_reader",
     "SELECT * FROM dataset_entrainement LIMIT 1", None, True),
    ("ml_reader NE PEUT PAS lire la table publication", "ml_reader",
     "SELECT * FROM publication LIMIT 1", None, False, "permission denied"),
    ("ml_reader NE PEUT PAS écrire", "ml_reader",
     "INSERT INTO editeur VALUES ('x', 'media')", None, False, "permission denied"),
    # --- Contraintes d'intégrité (règles de gestion)
    ("R4 : label binaire hors {vrai, faux} refusé", "etl_writer", PUBLICATION + """
        INSERT INTO verificateur VALUES ('test_verif', 'fact_checker');
        INSERT INTO verdict VALUES ('test_1', 'test_verif', 'Bof', 'faux', 'peut-etre', 1,
                                    'fact_checker', 'elevee');""", None, False, "label"),
    ("R5 : classe fine inconnue refusée", "etl_writer", PUBLICATION + """
        INSERT INTO verificateur VALUES ('test_verif', 'fact_checker');
        INSERT INTO verdict VALUES ('test_1', 'test_verif', 'X', 'classe_inventee', NULL, NULL,
                                    'fact_checker', 'elevee');""", None, False, "classe_fine"),
    ("R7 : publication RSS destinée à l'entraînement refusée", "etl_writer",
     PUBLICATION.replace("'exclu'", "'entrainement'").replace("'test_src', 'api'", "'rss', 'rss'")
     .replace("('test_1', 'test_src'", "('test_1', 'rss'"), None, False, "r7_rss_inference"),
    ("R9 : image valide de 50 px refusée", "etl_writer",
     "INSERT INTO image (url_image, largeur, hauteur, nb_publications, statut, valide) "
     "VALUES ('https://exemple.test/i.jpg', 50, 50, 1, 'ok', true)", None, False, "r9_image_valide"),
    ("R1 : identifiant en double refusé", "etl_writer",
     PUBLICATION + PUBLICATION.replace(CONTEXTE, "").replace("/1'", "/2'"), None, False,
     "publication_pkey"),
]


def main() -> int:
    echecs = 0
    print(f"{'Test':62} {'Attendu':9} {'Obtenu':9} Résultat")
    print("-" * 95)

    # Authentification : un mauvais mot de passe doit être refusé
    try:
        connexion("etl_writer", "mauvais_mot_de_passe").close()
        auth_ok = False
    except psycopg2.OperationalError:
        auth_ok = True
    echecs += not auth_ok
    print(f"{'Connexion avec un mauvais mot de passe refusée':62} {'refusé':9} "
          f"{'refusé' if auth_ok else 'autorisé':9} {'OK' if auth_ok else 'ÉCHEC'}")

    for description, role, sql, params, attendu, *motif in TESTS:
        obtenu, message = essaie(role, sql, params)
        # Un refus attendu doit venir de la BONNE contrainte (motif), pas d'une autre erreur
        ok = obtenu == attendu and (not motif or motif[0] in message)
        echecs += not ok
        print(f"{description:62} {'autorisé' if attendu else 'refusé':9} "
              f"{'autorisé' if obtenu else 'refusé':9} {'OK' if ok else 'ÉCHEC'}")
        if not obtenu:
            print(f"    -> {message}")

    print("-" * 95)
    print(f"{len(TESTS) + 1 - echecs}/{len(TESTS) + 1} tests réussis")
    return 1 if echecs else 0


if __name__ == "__main__":
    sys.exit(main())
