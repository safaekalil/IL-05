# IL-05 — Analyse de l'activité open source sur GitHub

Plateforme Big Data qui collecte les événements publics GitHub (GH Archive),
les ingère dans Kafka, les stocke dans un lakehouse Hudi sur MinIO, les
traite avec Spark (Spark SQL, KMeans), orchestre le tout avec Airflow et
présente les résultats dans un tableau de bord Superset.

```
GH Archive ─► Kafka (github_events) ─► Bronze (MinIO) ─► Silver Hudi ─► Gold Hudi
                                                                          │
                       Superset ◄── PostgreSQL il05_gold ◄── Spark (étape 3 : SQL, tendances, KMeans)

            Orchestration : Airflow (DAG il05_github_pipeline) · Déploiement : Docker Compose
```

## Lancement

```bash
cp .env.example .env        # puis changer les mots de passe
docker compose up -d --build
```

| Interface | Adresse | Identifiants |
|-----------|---------|--------------|
| Airflow   | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` du `.env` |
| Superset  | http://localhost:8088/superset/dashboard/il05-github/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| MinIO     | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |

Ordre de démarrage :

1. Kafka, MinIO et PostgreSQL démarrent ; le bucket `github-lakehouse` est créé.
2. Le conteneur `pipeline` exécute les étapes 1 et 2 (`scripts/run_pipeline.sh`).
3. Ensuite, le scheduler Airflow démarre et lance le DAG `il05_github_pipeline`.
   Les étapes 1 et 2 déjà validées sont sautées ; les étapes 3 et 4 sont
   calculées, puis le tableau de bord est créé dans Superset.

Le premier lancement est long : téléchargement des paquets Spark et
calcul complet. Les lancements suivants réutilisent les points de reprise
(`reports/pipeline_state/*.done`).

## Organisation du dépôt

| Dossier | Contenu | Responsable |
|---------|---------|-------------|
| `scripts/etape1/` | Téléchargement GH Archive, producteur et consommateur Kafka | Étudiant 1 |
| `scripts/etape2/` | Bronze, Silver Hudi, Gold Hudi, tests upsert et incrémental | Étudiant 2 |
| `scripts/etape3/` | Statistiques Spark SQL, tendances horaires, KMeans | Étudiant 3 |
| `scripts/etape4/`, `airflow/`, `superset/`, `postgres/` | Orchestration Airflow, restitution, tableau de bord | Étudiant 4 |
| `docker-compose.yml` | Toute la plateforme | Équipe |

---

## Étape 4 — Orchestration Airflow et tableau de bord

### Services ajoutés

| Service | Rôle |
|---------|------|
| `postgres` | Une instance PostgreSQL 16 avec trois bases : `airflow` (métadonnées Airflow), `superset` (métadonnées Superset) et `il05_gold` (zone de restitution lue par Superset). |
| `airflow-init` | Crée le schéma Airflow et le compte administrateur. |
| `airflow-webserver` | Interface Airflow (port 8080). |
| `airflow-scheduler` | Planifie le DAG et exécute les tâches (LocalExecutor). L'image contient Java 17 et PySpark 3.5.3 et monte `scripts/`, `data/` et `reports/` aux mêmes chemins (`/app/...`) que les conteneurs Spark. |
| `superset` | Tableau de bord (port 8088). |

### DAG `il05_github_pipeline`

Planification horaire (`@hourly`), sans rattrapage, une seule exécution à
la fois, 2 nouvelles tentatives par tâche avec délai croissant.

```
verifier_services
 └─ etape1_ingestion   telecharger_gharchive → valider_archives → creer_topic_kafka
 │                     → produire_kafka → valider_consommateur_kafka
 └─ etape2_lakehouse   bronze → silver_hudi → langages_historiques → gold_hudi → tests_hudi
 └─ etape3_analytics   verifier_entrees_gold → statistiques_gold → tendances
 │                     → kmeans_depots → tests_etape3
 └─ etape4_restitution exporter_gold_postgres → controle_qualite → publier_dashboard
```

* Chaque tâche appelle `scripts/etape4/pipeline_tasks.sh <tâche>`, qui
  lance les scripts des étapes 1 à 3 **sans les modifier**, avec les mêmes
  options `spark-submit` que `run_pipeline.sh`.
* **Idempotence** : les mêmes points de reprise que `run_pipeline.sh`
  (`reports/pipeline_state/*.done`) sont utilisés. Le producteur Kafka n'est
  relancé que si le topic est vide, donc une exécution horaire ne duplique
  jamais les messages ; si Gold est reconstruit, les étapes 3 et 4 sont
  invalidées et recalculées automatiquement.
* **Paramètre `force_refresh`** (Trigger DAG w/ config) : recalcule les
  étapes 3 et 4 même si elles sont déjà validées.

### Zone de restitution PostgreSQL

Superset ne lit pas directement les fichiers Parquet/Hudi de MinIO.
`export_gold_to_postgres.py` (job Spark) copie les 14 tables Gold de
l'étape 3 (`s3a://github-lakehouse/gold/etape3/`) dans la base `il05_gold`,
sous le préfixe `gold_` :

* chaque table est chargée dans une table temporaire puis remplacée en une
  seule transaction (le tableau de bord ne voit jamais une table à moitié
  chargée) ;
* une clé primaire est posée sur la clé métier (pas de doublons) ;
* chaque export est tracé dans `gold_export_log`.

### Contrôle qualité

`quality_checks.py` vérifie, après chaque export :

* même nombre de lignes que dans le lakehouse, aucune clé vide ;
* même total d'événements (130 432) dans toutes les tables d'activité ;
* les 23 heures du 01/01/2015 présentes ;
* chaque dépôt affecté à un cluster KMeans.

Une seule anomalie fait échouer la tâche, et le tableau de bord n'est pas
republié. Résultat : `reports/etape4/quality_report.json`.

### Tableau de bord Superset

Créé ou mis à jour par `superset_dashboard.py` via l'API REST (relançable
sans créer de doublons) :

| Section | Graphiques |
|---------|------------|
| Indicateurs | événements analysés, dépôts actifs, contributeurs, langages identifiés |
| Évolution | push, pull requests et issues heure par heure |
| Langages | top 10 des langages, évolution horaire des 6 premiers, plus fortes hausses |
| Dépôts | dépôts tendance (plus forte hausse sur une heure), dépôts les plus actifs, contributeurs les plus actifs |
| KMeans | répartition des dépôts par cluster, profil moyen de chaque cluster |

Filtres : **Période** (plage horaire) et **Langage**.

### Rapports produits

`reports/etape4/` : `services_report.json`, `export_report.json`,
`quality_report.json`, `dashboard_report.json`.

### Commandes utiles

```bash
# Suivre le DAG
docker compose logs -f airflow-scheduler

# Lancer une tâche à la main (dans le conteneur Airflow)
docker compose exec airflow-scheduler bash /app/scripts/etape4/pipeline_tasks.sh controle_qualite

# Relancer tout le DAG en recalculant les étapes 3 et 4
docker compose exec airflow-scheduler airflow dags trigger il05_github_pipeline --conf '{"force_refresh": true}'

# Interroger la base de restitution
docker compose exec postgres psql -U il05 -d il05_gold -c "SELECT * FROM gold_top_languages"
```

### Limites

* Les scripts des étapes 1 à 3 traitent une journée fixe (01/01/2015, 23
  archives, totaux attendus codés en dur). L'exécution horaire du DAG
  vérifie et maintient la chaîne à jour, mais n'ingère pas d'heure nouvelle :
  il faudrait pour cela paramétrer la date dans ces scripts.
* Mots de passe par défaut à changer dans `.env` en dehors d'une démonstration.
