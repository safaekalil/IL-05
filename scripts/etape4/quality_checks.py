"""Controle qualite de la zone de restitution (base PostgreSQL Gold).

Verifie, apres l'export, que les donnees affichees par le tableau de
bord sont completes et coherentes avec le lakehouse :

  1. chaque table existe et contient le meme nombre de lignes que
     la table Gold exportee (rapport export_report.json) ;
  2. aucune cle n'est vide ;
  3. le total des evenements est le meme dans toutes les tables
     d'activite (et egal au total attendu par l'etape 3) ;
  4. les 23 heures du 01/01/2015 sont presentes ;
  5. chaque depot a un cluster KMeans et les profils couvrent tous
     les depots.

Le resultat est ecrit dans reports/etape4/quality_report.json. Une
seule anomalie fait echouer la tache Airflow.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from psycopg2 import sql  # noqa: E402

from il05_config import (  # noqa: E402
    EXPECTED_GOLD_EVENTS,
    EXPECTED_HOURS,
    EXPORTED_TABLES,
    connect_gold_db,
    read_report,
    write_report,
)

# Tables dont la somme de total_events doit etre egale au total Gold.
EVENT_TOTAL_TABLES = [
    "gold_hourly_activity",
    "gold_language_stats",
    "gold_language_hourly",
    "gold_language_trends",
    "gold_language_repo_stats",
    "gold_repo_stats",
    "gold_contributor_stats",
]


class Checks:
    def __init__(self, cur):
        self.cur = cur
        self.results = []

    def scalar(self, query, params=None):
        self.cur.execute(query, params)
        return self.cur.fetchone()[0]

    def check(self, name, ok, detail):
        self.results.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name} : {detail}")


def run_checks(cur):
    c = Checks(cur)
    export = read_report("export_report.json") or {}
    exported = export.get("tables", {})

    # 1. Existence et nombre de lignes
    for target, keys in EXPORTED_TABLES.values():
        exists = c.scalar("SELECT to_regclass(%s) IS NOT NULL", [target])
        if not exists:
            c.check(f"{target} existe", False, "table absente")
            continue

        rows = c.scalar(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(target)))
        expected = exported.get(target, {}).get("rows")
        c.check(
            f"{target} lignes",
            rows > 0 and (expected is None or rows == expected),
            f"{rows} lignes" + (f" (export : {expected})" if expected is not None else ""),
        )

        # 2. Cles non vides
        null_keys = c.scalar(
            sql.SQL("SELECT count(*) FROM {} WHERE {}").format(
                sql.Identifier(target),
                sql.SQL(" OR ").join(
                    sql.SQL("{} IS NULL").format(sql.Identifier(k)) for k in keys
                ),
            )
        )
        c.check(f"{target} cles", null_keys == 0, f"{null_keys} cle(s) NULL")

    # 3. Totaux d'evenements coherents
    for table in EVENT_TOTAL_TABLES:
        if not c.scalar("SELECT to_regclass(%s) IS NOT NULL", [table]):
            continue
        total = c.scalar(
            sql.SQL("SELECT coalesce(sum(total_events), 0) FROM {}").format(sql.Identifier(table))
        )
        c.check(
            f"{table} total",
            total == EXPECTED_GOLD_EVENTS,
            f"{total} evenements (attendu {EXPECTED_GOLD_EVENTS})",
        )

    # 4. Couverture horaire
    hours = c.scalar("SELECT count(DISTINCT hour_start) FROM gold_hourly_activity")
    c.check("heures couvertes", hours == EXPECTED_HOURS, f"{hours}/{EXPECTED_HOURS} heures")

    # 5. Clustering KMeans
    repos = c.scalar("SELECT count(*) FROM gold_repo_stats")
    clustered = c.scalar(
        """
        SELECT count(*) FROM gold_repo_stats r
        JOIN gold_repo_clusters k USING (repo_name)
        """
    )
    c.check("depots clusterises", clustered == repos, f"{clustered}/{repos} depots")

    profiled = c.scalar("SELECT coalesce(sum(repo_count), 0) FROM gold_cluster_profiles")
    c.check("profils de clusters", profiled == repos, f"{profiled}/{repos} depots")

    return c.results


def main():
    with connect_gold_db() as conn, conn.cursor() as cur:
        results = run_checks(cur)

    failed = [r for r in results if r["status"] == "FAIL"]
    write_report(
        "quality_report.json",
        {
            "status": "FAIL" if failed else "PASS",
            "checks": len(results),
            "failed": len(failed),
            "results": results,
        },
    )

    if failed:
        raise SystemExit(f"Controle qualite : {len(failed)} anomalie(s)")

    print(f"PASS : {len(results)} controles qualite reussis")


if __name__ == "__main__":
    main()
