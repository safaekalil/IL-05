"""DAG Airflow du projet IL-05 : analyse de l'activite open source GitHub.

Orchestration de toute la chaine Big Data, de GH Archive au tableau de
bord Superset :

    verifier_services
      -> etape1_ingestion   (GH Archive -> Kafka)
      -> etape2_lakehouse   (Kafka -> Bronze -> Silver Hudi -> Gold Hudi)
      -> etape3_analytics   (Spark SQL, tendances, KMeans)
      -> etape4_restitution (export PostgreSQL, controle qualite, Superset)

Chaque tache appelle scripts/etape4/pipeline_tasks.sh, qui lance les
scripts des etapes 1 a 3 sans les modifier. Les points de reprise
(reports/pipeline_state/*.done) rendent le DAG idempotent : une etape
deja validee est sautee, donc l'execution horaire ne recalcule que ce
qui a change.

Parametre "force_refresh" (declenchement manuel) : recalcule les
etapes 3 et 4 meme si elles sont deja validees.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

TASKS_SCRIPT = "/app/scripts/etape4/pipeline_tasks.sh"


def log_failure(context):
    """Message lisible dans les logs du scheduler en cas d'echec."""
    ti = context["task_instance"]
    print(
        f"[ALERTE IL-05] La tache {ti.task_id} a echoue "
        f"(essai {ti.try_number}, run {context['run_id']}). Logs : {ti.log_url}"
    )


default_args = {
    "owner": "il05-etudiant4",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=60),
    "on_failure_callback": log_failure,
}


def step(task_id, command, doc, timeout_minutes=60, retries=None):
    """Une tache du pipeline = un appel de pipeline_tasks.sh."""
    extra = {} if retries is None else {"retries": retries}
    return BashOperator(
        task_id=task_id,
        # L'espace final evite que Airflow prenne la commande pour un template Jinja.
        bash_command=f"bash {TASKS_SCRIPT} {command} ",
        env={"IL05_FORCE_REFRESH": "{{ 'true' if params.force_refresh else 'false' }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=timeout_minutes),
        doc_md=doc,
        **extra,
    )


with DAG(
    dag_id="il05_github_pipeline",
    description="IL-05 : GH Archive -> Kafka -> Hudi -> Spark -> PostgreSQL -> Superset",
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=4),
    params={
        "force_refresh": Param(
            False,
            type="boolean",
            description="Recalculer les etapes 3 et 4 meme si elles sont deja validees",
        )
    },
    tags=["il05", "big-data", "github"],
    doc_md=__doc__,
) as dag:

    verifier_services = step(
        "verifier_services",
        "verifier_services",
        "Attend que Kafka, MinIO et PostgreSQL repondent (Superset : simple avertissement).",
        timeout_minutes=10,
    )

    # ------------------------------------------
    # Etape 1 : collecte GH Archive et ingestion Kafka
    # ------------------------------------------
    with TaskGroup("etape1_ingestion", tooltip="GH Archive -> Kafka") as etape1:
        telecharger = step(
            "telecharger_gharchive", "telecharger",
            "Telecharge les 23 archives horaires du 01/01/2015 (deja presentes : sautees).",
        )
        valider_archives = step(
            "valider_archives", "valider_archives",
            "Lit et valide les evenements JSON (207 338 evenements attendus).",
        )
        creer_topic = step(
            "creer_topic_kafka", "creer_topic",
            "Cree le topic github_events (3 partitions) s'il n'existe pas.",
            timeout_minutes=10,
        )
        produire = step(
            "produire_kafka", "produire_kafka",
            "Publie les evenements dans Kafka, seulement si le topic est vide.",
        )
        valider_kafka = step(
            "valider_consommateur_kafka", "valider_kafka",
            "Relit le topic et verifie qu'aucun message ne manque ni n'est duplique.",
        )
        telecharger >> valider_archives >> creer_topic >> produire >> valider_kafka

    # ------------------------------------------
    # Etape 2 : Data Lake Bronze et Lakehouse Hudi
    # ------------------------------------------
    with TaskGroup("etape2_lakehouse", tooltip="Bronze -> Silver Hudi -> Gold Hudi") as etape2:
        bronze = step(
            "bronze", "bronze",
            "Kafka -> zone Bronze (JSON brut dans MinIO).",
        )
        silver = step(
            "silver_hudi", "silver",
            "Bronze -> table Hudi Silver (nettoyage, dedoublonnage, upserts).",
        )
        langages = step(
            "langages_historiques", "langages",
            "Extrait le langage des depots pour enrichir les evenements.",
        )
        gold = step(
            "gold_hudi", "gold",
            "Silver -> tables Hudi Gold par langage et par depot.",
        )
        tests_hudi = step(
            "tests_hudi", "tests_hudi",
            "Tests upsert et lecture incrementale Hudi.",
        )
        bronze >> silver >> langages >> gold >> tests_hudi

    # ------------------------------------------
    # Etape 3 : traitements Spark et KMeans
    # ------------------------------------------
    with TaskGroup("etape3_analytics", tooltip="Spark SQL, tendances, KMeans") as etape3:
        previous = None
        for task_id, script, doc in [
            ("verifier_entrees_gold", "check_gold_inputs.py", "Verifie les tables Gold Hudi de l'etape 2."),
            ("statistiques_gold", "gold_analytics.py", "Statistiques par langage, depot, contributeur et heure."),
            ("tendances", "trends_analytics.py", "Classements et croissance heure par heure."),
            ("kmeans_depots", "kmeans_clustering.py", "Clustering KMeans des depots (choix de K par silhouette)."),
            ("tests_etape3", "test_etape3.py", "Validation complete des tables de l'etape 3."),
        ]:
            task = step(task_id, f"etape3 {script}", doc)
            if previous is not None:
                previous >> task
            previous = task

    # ------------------------------------------
    # Etape 4 : restitution
    # ------------------------------------------
    with TaskGroup("etape4_restitution", tooltip="PostgreSQL, qualite, Superset") as etape4:
        exporter = step(
            "exporter_gold_postgres", "exporter",
            "Copie les tables Gold de l'etape 3 dans PostgreSQL pour Superset.",
        )
        controle_qualite = step(
            "controle_qualite", "controle_qualite",
            "Lignes, cles, totaux d'evenements, couverture horaire et clusters.",
            timeout_minutes=10,
        )
        dashboard = step(
            "publier_dashboard", "dashboard",
            "Cree ou met a jour le tableau de bord Superset (idempotent).",
            timeout_minutes=15,
            retries=5,
        )
        exporter >> controle_qualite >> dashboard

    verifier_services >> etape1 >> etape2 >> etape3 >> etape4
