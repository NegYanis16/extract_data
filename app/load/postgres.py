"""Chargement du jeu de données transformé dans la base PostgreSQL CheckIt.

Deux temps, volontairement séparés :
1. decoupe_en_tables() : la table « à plat » de l'étape 3 (1 ligne = 1 publication) est
   découpée en tables normalisées (1 table par entité du modèle conceptuel). Pur pandas,
   sans base de données : testable unitairement.
2. charge()            : écrit ces tables dans PostgreSQL, en UNE transaction (tout ou rien),
   par « upsert » (INSERT … ON CONFLICT DO UPDATE) : relancer le DAG ne crée aucun doublon.

Sécurité :
- les données personnelles (auteur, auteur_affirmation) sont chiffrées PAR LA BASE avec
  pgp_sym_encrypt ; la clé est passée en paramètre de requête, jamais écrite dans le code ;
- toutes les valeurs passent par des paramètres psycopg2 (%s) : aucune injection SQL possible.
"""

from dataclasses import dataclass

import numpy as np
import pandas as pd

from app.helpers.logger import get_logger

logger = get_logger("load.postgres")

# Valeurs des tables de référence, déduites du type de source (voir docs/04_schema_donnees.md)
METHODE_EXTRACTION = {"dataset": "téléchargement de fichiers", "api": "API REST", "rss": "lecture de flux RSS"}
ROLE_EDITEUR = {"dataset": "communaute", "api": "fact_checker", "rss": "media"}
# Fakeddit n'a pas de vérificateur humain : son label est déduit du subreddit (supervision distante)
VERIFICATEUR_FAKEDDIT = "Fakeddit"

COLONNES_IMAGE = ["url_image", "empreinte", "chemin_local", "format", "largeur", "hauteur", "ratio",
                  "nb_publications", "statut", "valide", "motif_invalidite"]
COLONNES_PUBLICATION = [
    "id", "source", "editeur", "url_image", "url", "domaine", "titre", "texte", "texte_modele", "langue",
    "auteur", "auteur_affirmation",       # en clair ici, chiffrées au moment de l'INSERT
    "date_publication", "annee_publication", "date_collecte", "date_affirmation",
    "nb_mots_titre", "nb_caracteres_titre", "part_majuscules_titre", "titre_court", "est_multimodale",
    "usage", "subreddit", "score", "nb_commentaires", "ratio_votes", "flux",
]
COLONNES_VERDICT = ["publication_id", "verificateur", "verdict_original", "classe_fine", "label_binaire",
                    "label_binaire_num", "origine_label", "fiabilite_label"]


@dataclass
class Tables:
    """Le jeu de données découpé en une DataFrame par table de la base."""
    sources: pd.DataFrame
    editeurs: pd.DataFrame
    verificateurs: pd.DataFrame
    images: pd.DataFrame
    publications: pd.DataFrame
    verdicts: pd.DataFrame

    def tailles(self) -> dict[str, int]:
        return {nom: len(table) for nom, table in self.__dict__.items()}


# =============================================================================
# 1. Découpage en tables normalisées
# =============================================================================
def _colonne(df: pd.DataFrame, nom: str) -> pd.Series:
    """Colonne si elle existe, sinon colonne vide (ex. image_chemin sans téléchargement des images)."""
    return df[nom] if nom in df.columns else pd.Series(pd.NA, index=df.index)


def decoupe_en_tables(df: pd.DataFrame) -> Tables:
    """Transforme la table dénormalisée de l'étape 3 en tables du modèle conceptuel."""
    sources = (df[["source", "type_source"]].drop_duplicates("source")
               .rename(columns={"source": "nom"}))
    sources["methode_extraction"] = sources["type_source"].map(METHODE_EXTRACTION)

    editeurs = (df[["editeur", "type_source"]].drop_duplicates("editeur")
                .rename(columns={"editeur": "nom"}))
    editeurs["role"] = editeurs["type_source"].map(ROLE_EDITEUR)
    editeurs = editeurs[["nom", "role"]]

    # --- Verdicts : seules les publications qui ont une classe fine en ont un (jamais le RSS)
    avec_verdict = df[df["classe_fine"].notna()].copy()
    # Vérificateur absent : « Fakeddit » pour la supervision distante ; pour un fact-checker
    # dont le nom n'a pas été fourni par l'API, son site (l'éditeur) en tient lieu
    remplacement = avec_verdict["editeur"].where(avec_verdict["origine_label"] == "fact_checker",
                                                 VERIFICATEUR_FAKEDDIT)
    avec_verdict["verificateur"] = _colonne(avec_verdict, "verificateur").fillna(remplacement)
    verdicts = avec_verdict.rename(columns={"id": "publication_id"})[COLONNES_VERDICT]

    verificateurs = (avec_verdict[["verificateur", "origine_label"]].drop_duplicates("verificateur")
                     .rename(columns={"verificateur": "nom", "origine_label": "type"}))

    # --- Images : 1 ligne par URL (une même image peut illustrer plusieurs publications)
    images = pd.DataFrame({
        "url_image": df["image_url"],
        "empreinte": _colonne(df, "image_empreinte"),
        "chemin_local": _colonne(df, "image_chemin"),
        "format": df["image_format"],
        "largeur": df["image_largeur"].round().astype("Int64"),
        "hauteur": df["image_hauteur"].round().astype("Int64"),
        "ratio": df["ratio_image"],
        "nb_publications": df["nb_publications_image"],
        "statut": df["statut_image"],
        "valide": df["image_valide"],
        "motif_invalidite": df["motif_image_invalide"],
    }).dropna(subset=["url_image"]).drop_duplicates("url_image")[COLONNES_IMAGE]

    # --- Publications : les entiers stockés en décimal (à cause des NaN) redeviennent des entiers
    publications = df.rename(columns={"image_url": "url_image"}).copy()
    # Colonnes propres à une source : absentes si le lot ne contient aucune donnée de cette source
    for colonne in ["auteur", "auteur_affirmation", "date_affirmation", "subreddit", "score",
                    "nb_commentaires", "ratio_votes", "flux"]:
        publications[colonne] = _colonne(publications, colonne)
    for colonne in ["score", "nb_commentaires"]:
        publications[colonne] = pd.to_numeric(publications[colonne]).round().astype("Int64")
    publications = publications[COLONNES_PUBLICATION]

    return Tables(sources=sources[["nom", "type_source", "methode_extraction"]], editeurs=editeurs,
                  verificateurs=verificateurs, images=images, publications=publications, verdicts=verdicts)


def _en_lignes(table: pd.DataFrame) -> list[tuple]:
    """Convertit une DataFrame en tuples de types Python natifs (psycopg2 ne connaît pas numpy).

    NaN / NA / NaT -> None (NULL en SQL) ; numpy.int64 -> int ; pd.Timestamp -> datetime.
    """
    def natif(valeur):
        if valeur is None or (not isinstance(valeur, (list, dict)) and pd.isna(valeur)):
            return None
        if isinstance(valeur, np.generic):
            return valeur.item()
        if isinstance(valeur, pd.Timestamp):
            return valeur.to_pydatetime()
        return valeur

    return [tuple(natif(v) for v in ligne) for ligne in table.itertuples(index=False, name=None)]


# =============================================================================
# 2. Écriture dans PostgreSQL
# =============================================================================
def _upsert(cur, table: str, colonnes: list[str], cle: str, lignes: list[tuple],
            template: str | None = None, ne_pas_modifier: tuple[str, ...] = (),
            extra_maj: str = "") -> tuple[int, int]:
    """INSERT … ON CONFLICT (clé) DO UPDATE. Renvoie (nb insérées, nb mises à jour).

    `RETURNING (xmax = 0)` : astuce PostgreSQL classique, vrai si la ligne vient d'être
    insérée, faux si elle existait déjà et a été mise à jour.
    """
    # Import local : psycopg2 n'est installé que dans l'image Airflow, le découpage en tables
    # (decoupe_en_tables) reste ainsi testable sans lui
    from psycopg2.extras import execute_values

    if not lignes:
        return 0, 0
    a_modifier = [c for c in colonnes if c != cle and c not in ne_pas_modifier]
    maj = ", ".join(f"{c} = EXCLUDED.{c}" for c in a_modifier) + extra_maj
    sql = (f"INSERT INTO {table} ({', '.join(colonnes)}) VALUES %s "
           f"ON CONFLICT ({cle}) DO " + (f"UPDATE SET {maj}" if maj else "NOTHING")
           + " RETURNING (xmax = 0)")
    resultats = execute_values(cur, sql, lignes, template=template, page_size=500, fetch=True)
    inserees = sum(1 for (est_nouvelle,) in resultats if est_nouvelle)
    return inserees, len(resultats) - inserees


def debute_chargement(cur, run_id: str) -> int:
    """Crée (ou réinitialise, en cas de nouvelle tentative) la ligne du run dans `chargement`."""
    cur.execute("""
        INSERT INTO chargement (run_id) VALUES (%s)
        ON CONFLICT (run_id) DO UPDATE SET debut = now(), fin = NULL, statut = 'en_cours'
        RETURNING id""", (run_id,))
    return cur.fetchone()[0]


def charge(conn, tables: Tables, run_id: str, cle_chiffrement: str) -> dict:
    """Charge toutes les tables en UNE transaction : en cas d'erreur, rien n'est écrit.

    Ordre imposé par les clés étrangères : références -> images -> publications -> verdicts.
    """
    bilan = {}
    with conn:                      # commit si tout réussit, rollback sinon
        with conn.cursor() as cur:
            chargement_id = debute_chargement(cur, run_id)

            bilan["source_donnees"] = _upsert(cur, "source_donnees", ["nom", "type_source", "methode_extraction"],
                                              "nom", _en_lignes(tables.sources))
            bilan["editeur"] = _upsert(cur, "editeur", ["nom", "role"], "nom", _en_lignes(tables.editeurs))
            bilan["verificateur"] = _upsert(cur, "verificateur", ["nom", "type"], "nom",
                                            _en_lignes(tables.verificateurs))
            bilan["image"] = _upsert(cur, "image", COLONNES_IMAGE, "url_image", _en_lignes(tables.images))

            # Publications : auteur et auteur_affirmation sont chiffrés par pgp_sym_encrypt.
            # Le template remplace leurs deux %s par un appel de fonction, la clé en paramètre.
            colonnes_sql = [c if c not in ("auteur", "auteur_affirmation") else f"{c}_chiffre"
                            for c in COLONNES_PUBLICATION] + ["chargement_id"]
            marqueurs = ["pgp_sym_encrypt(%s, %s)" if c in ("auteur", "auteur_affirmation") else "%s"
                         for c in COLONNES_PUBLICATION] + ["%s"]
            lignes = []
            for ligne in _en_lignes(tables.publications):
                valeurs = []
                for colonne, valeur in zip(COLONNES_PUBLICATION, ligne):
                    valeurs += [valeur, cle_chiffrement] if colonne in ("auteur", "auteur_affirmation") else [valeur]
                lignes.append(tuple(valeurs) + (chargement_id,))
            bilan["publication"] = _upsert(
                cur, "publication", colonnes_sql, "id", lignes,
                template="(" + ", ".join(marqueurs) + ")",
                ne_pas_modifier=("chargement_id",),       # garde le run qui l'a insérée en premier
                extra_maj=", mis_a_jour_le = now()")

            bilan["verdict"] = _upsert(cur, "verdict", COLONNES_VERDICT, "publication_id",
                                       _en_lignes(tables.verdicts))

            inserees, mises_a_jour = bilan["publication"]
            cur.execute("""UPDATE chargement SET nb_lignes_lues = %s, nb_inserees = %s, nb_mises_a_jour = %s
                           WHERE id = %s""", (len(tables.publications), inserees, mises_a_jour, chargement_id))

    resume = {table: {"inserees": i, "mises_a_jour": m} for table, (i, m) in bilan.items()}
    for table, compte in resume.items():
        logger.info("[chargement] %-15s insérées=%d | mises à jour=%d", table, compte["inserees"],
                    compte["mises_a_jour"])
    return {"chargement_id": chargement_id, "tables": resume}


def verifie_chargement(conn, ids_attendus: set[str], run_id: str) -> dict:
    """Contrôles APRÈS chargement. Lève une erreur si la base ne reflète pas le jeu de données.

    - toutes les publications du fichier sont bien en base ;
    - les règles inter-tables (R6, R7, R8) sont respectées (vue violations_regles vide) ;
    - les données personnelles sont bien chiffrées (aucune valeur en clair).
    Le résultat (succès / échec) est inscrit dans la table `chargement`.
    """
    with conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM publication WHERE id = ANY(%s)", (list(ids_attendus),))
        manquantes = len(ids_attendus) - cur.rowcount

        cur.execute("SELECT regle, count(*) FROM violations_regles GROUP BY regle")
        violations = dict(cur.fetchall())

        # Un texte chiffré par pgp_sym_encrypt commence toujours par l'octet 0xC3 (paquet OpenPGP)
        cur.execute("""SELECT count(*) FROM publication
                       WHERE auteur_chiffre IS NOT NULL AND get_byte(auteur_chiffre, 0) <> 195""")
        non_chiffrees = cur.fetchone()[0]

        cur.execute("""SELECT count(*), count(*) FILTER (WHERE usage = 'entrainement' AND est_multimodale)
                       FROM publication""")
        total, entrainement_multimodal = cur.fetchone()
        cur.execute("SELECT count(*) FROM dataset_entrainement")
        dataset_entrainement = cur.fetchone()[0]

        resultat = {"publications_attendues": len(ids_attendus), "publications_manquantes": manquantes,
                    "violations_regles": violations, "auteurs_non_chiffres": non_chiffrees,
                    "publications_en_base": total, "entrainement_multimodal": entrainement_multimodal,
                    "lignes_vue_dataset_entrainement": dataset_entrainement}
        succes = manquantes == 0 and not violations and non_chiffrees == 0
        cur.execute("UPDATE chargement SET fin = now(), statut = %s WHERE run_id = %s",
                    ("succes" if succes else "echec", run_id))

    for cle, valeur in resultat.items():
        logger.info("[verification] %s : %s", cle, valeur)
    if not succes:
        raise ValueError(f"Vérification du chargement en échec : {resultat}")
    return resultat
