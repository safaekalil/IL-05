"""Cree ou met a jour le tableau de bord Superset du projet IL-05.

Le script passe par l'API REST de Superset et peut etre relance autant
de fois que necessaire : il retrouve les objets existants par leur nom
et les met a jour au lieu de les dupliquer.

  1. connexion a la base PostgreSQL "il05_gold" ;
  2. un dataset par table Gold exportee ;
  3. les graphiques (indicateurs, evolution horaire, langages,
     depots tendance, clusters KMeans) ;
  4. le tableau de bord "IL-05 - Activite open source GitHub" avec
     deux filtres : periode et langage.
"""
import json
import os
import sys
import time

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from il05_config import (  # noqa: E402
    EXPORTED_TABLES,
    SUPERSET_PASSWORD,
    SUPERSET_URL,
    SUPERSET_USER,
    gold_db_sqlalchemy_uri,
    write_report,
)

DATABASE_NAME = "IL-05 Gold (PostgreSQL)"
DASHBOARD_TITLE = "IL-05 - Activite open source GitHub"
DASHBOARD_SLUG = "il05-github"
SCHEMA = "public"


# ==============================================
# 1. CLIENT API
# ==============================================

class Superset:
    def __init__(self, url, user, password):
        self.url = url
        self.session = requests.Session()
        self.wait_until_ready()

        token = self.session.post(
            f"{url}/api/v1/security/login",
            json={"username": user, "password": password, "provider": "db", "refresh": True},
            timeout=30,
        )
        token.raise_for_status()
        self.session.headers["Authorization"] = "Bearer " + token.json()["access_token"]

        csrf = self.session.get(f"{url}/api/v1/security/csrf_token/", timeout=30)
        csrf.raise_for_status()
        self.session.headers["X-CSRFToken"] = csrf.json()["result"]
        self.session.headers["Referer"] = url

    def wait_until_ready(self, timeout=300):
        deadline = time.monotonic() + timeout
        while True:
            try:
                if self.session.get(f"{self.url}/health", timeout=10).ok:
                    return
            except requests.RequestException:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError(f"Superset ne repond pas sur {self.url}")
            print("Attente de Superset...")
            time.sleep(5)

    def call(self, method, path, **kwargs):
        response = self.session.request(method, f"{self.url}/api/v1/{path}", timeout=60, **kwargs)
        if not response.ok:
            raise RuntimeError(f"{method} {path} -> {response.status_code} : {response.text[:500]}")
        return response.json() if response.content else {}

    def find(self, resource, column, value, extra_filters=()):
        filters = [{"col": column, "opr": "eq", "value": value}, *extra_filters]
        query = {"filters": filters, "page_size": 100}
        result = self.call("GET", f"{resource}/", params={"q": json.dumps(query)})["result"]
        return result[0]["id"] if result else None

    def upsert(self, resource, column, value, payload, extra_filters=()):
        object_id = self.find(resource, column, value, extra_filters)
        if object_id is None:
            object_id = self.call("POST", f"{resource}/", json=payload)["id"]
            print(f"[CREE] {resource} : {value}")
        else:
            self.call("PUT", f"{resource}/{object_id}", json=payload)
            print(f"[MAJ ] {resource} : {value}")
        return object_id


# ==============================================
# 2. BASE ET DATASETS
# ==============================================

def setup_database(api):
    return api.upsert(
        "database",
        "database_name",
        DATABASE_NAME,
        {
            "database_name": DATABASE_NAME,
            "sqlalchemy_uri": gold_db_sqlalchemy_uri(),
            "expose_in_sqllab": True,
            "allow_run_async": False,
        },
    )


def setup_datasets(api, database_id):
    datasets = {}
    for table, _keys in EXPORTED_TABLES.values():
        dataset_id = api.find(
            "dataset",
            "table_name",
            table,
            [{"col": "database", "opr": "rel_o_m", "value": database_id}],
        )
        if dataset_id is None:
            dataset_id = api.call(
                "POST", "dataset/",
                json={"database": database_id, "schema": SCHEMA, "table_name": table},
            )["id"]
            print(f"[CREE] dataset : {table}")
        else:
            # Les colonnes peuvent changer si l'etape 3 evolue.
            api.call("PUT", f"dataset/{dataset_id}/refresh")
            print(f"[MAJ ] dataset : {table}")
        datasets[table] = dataset_id
    return datasets


# ==============================================
# 3. GRAPHIQUES
# ==============================================

def metric_sum(column, label):
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column},
        "aggregate": "SUM",
        "label": label,
    }


def metric_sql(expression, label):
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


def where(clause):
    return {"expressionType": "SQL", "clause": "WHERE", "sqlExpression": clause}


NO_UNKNOWN = where("language <> 'Unknown'")


def chart_specs():
    """(cle, titre, table, type, parametres, description)."""
    return [
        # ---- Indicateurs ----
        ("kpi_events", "Evenements analyses", "gold_hourly_activity", "big_number_total",
         {"metric": metric_sum("total_events", "Evenements"), "subheader": "01/01/2015, 00h-22h UTC",
          "y_axis_format": ",d"},
         "Nombre total d'evenements GitHub de la zone Gold."),
        ("kpi_repos", "Depots actifs", "gold_repo_stats", "big_number_total",
         {"metric": metric_sql("COUNT(*)", "Depots"), "subheader": "depots avec au moins un evenement",
          "y_axis_format": ",d"},
         "Nombre de depots distincts."),
        ("kpi_contributors", "Contributeurs", "gold_contributor_stats", "big_number_total",
         {"metric": metric_sql("COUNT(*)", "Contributeurs"), "subheader": "comptes ayant agi",
          "y_axis_format": ",d"},
         "Nombre de contributeurs distincts."),
        ("kpi_languages", "Langages identifies", "gold_language_stats", "big_number_total",
         {"metric": metric_sql("COUNT(*)", "Langages"), "adhoc_filters": [NO_UNKNOWN],
          "subheader": "hors langage inconnu", "y_axis_format": ",d"},
         "Nombre de langages de programmation identifies."),

        # ---- Evolution dans le temps ----
        ("hourly_activity", "Evolution horaire de l'activite", "gold_hourly_activity",
         "echarts_timeseries_line",
         {"x_axis": "hour_start", "time_grain_sqla": "PT1H",
          "metrics": [metric_sum("push_count", "Push"),
                      metric_sum("pull_request_event_count", "Pull requests"),
                      metric_sum("issue_event_count", "Issues")],
          "groupby": [], "row_limit": 1000, "markerEnabled": True, "rich_tooltip": True,
          "show_legend": True, "x_axis_title": "Heure (UTC)",
          "x_axis_time_format": "%H:%M", "y_axis_format": ",d"},
         "Push, pull requests et issues heure par heure."),

        # ---- Langages ----
        ("top_languages", "Langages les plus actifs", "gold_language_stats",
         "echarts_timeseries_bar",
         {"x_axis": "language", "metrics": [metric_sum("total_events", "Evenements")],
          "groupby": [], "adhoc_filters": [NO_UNKNOWN], "row_limit": 10,
          "x_axis_sort": "Evenements", "x_axis_sort_asc": True,
          "orientation": "horizontal", "show_legend": False, "show_value": True,
          "y_axis_format": ",d"},
         "Top 10 des langages par nombre d'evenements."),
        ("language_trends", "Langages en croissance (evolution horaire)", "gold_language_trends",
         "echarts_timeseries_line",
         {"x_axis": "hour_start", "time_grain_sqla": "PT1H",
          "metrics": [metric_sum("total_events", "Evenements")],
          "groupby": ["language"], "adhoc_filters": [NO_UNKNOWN],
          "series_limit": 6, "series_limit_metric": metric_sum("total_events", "Evenements"),
          "row_limit": 10000, "rich_tooltip": True, "show_legend": True,
          "x_axis_time_format": "%H:%M", "y_axis_format": ",d"},
         "Activite heure par heure des 6 langages les plus actifs."),
        ("growing_languages", "Plus fortes hausses par langage", "gold_top_growing_language",
         "table",
         {"query_mode": "raw", "show_cell_bars": False,
          "all_columns": ["hour_start", "language", "previous_events", "total_events",
                          "absolute_change", "growth_pct"],
          "order_by_cols": [json.dumps(["absolute_change", False])],
          "adhoc_filters": [where("growth_rank <= 3")], "row_limit": 15,
          "table_timestamp_format": "%H:%M"},
         "Langages dont l'activite augmente le plus d'une heure a l'autre."),

        # ---- Depots ----
        ("trending_repos", "Depots tendance (plus forte hausse sur une heure)", "gold_top_growing_repo",
         "table",
         {"query_mode": "raw", "show_cell_bars": False,
          "all_columns": ["hour_start", "repo_name", "previous_events", "total_events",
                          "absolute_change", "growth_pct"],
          "order_by_cols": [json.dumps(["absolute_change", False])],
          "adhoc_filters": [where("growth_rank <= 3")], "row_limit": 15,
          "table_timestamp_format": "%H:%M"},
         "Depots dont l'activite a le plus augmente par rapport a l'heure precedente."),
        ("top_repos", "Depots les plus actifs", "gold_repo_stats", "table",
         {"query_mode": "raw", "show_cell_bars": False,
          "all_columns": ["repo_name", "total_events", "push_count", "pull_request_event_count",
                          "issue_event_count", "distinct_actor_count"],
          "order_by_cols": [json.dumps(["total_events", False])], "row_limit": 15},
         "Classement des depots par nombre total d'evenements."),
        ("top_contributors", "Contributeurs les plus actifs", "gold_top_contributors", "table",
         {"query_mode": "raw", "show_cell_bars": False,
          "all_columns": ["activity_rank", "actor_login", "total_events", "distinct_repositories"],
          "order_by_cols": [json.dumps(["activity_rank", True])], "row_limit": 10},
         "Top 10 des contributeurs."),

        # ---- KMeans ----
        ("clusters_pie", "Repartition des depots par cluster KMeans", "gold_repo_clusters", "pie",
         {"groupby": ["cluster_id"], "metric": metric_sql("COUNT(*)", "Depots"),
          "row_limit": 20, "show_legend": True, "show_labels": True,
          "label_type": "key_percent", "number_format": ",d", "donut": True},
         "Nombre de depots dans chaque groupe trouve par KMeans."),
        ("clusters_profiles", "Profil moyen de chaque cluster", "gold_cluster_profiles", "table",
         {"query_mode": "aggregate", "groupby": ["cluster_id"],
          "metrics": [metric_sql("MAX(repo_count)", "Depots"),
                      metric_sql("ROUND(MAX(avg_push_count)::numeric, 1)", "Push (moy.)"),
                      metric_sql("ROUND(MAX(avg_pull_request_event_count)::numeric, 1)", "PR (moy.)"),
                      metric_sql("ROUND(MAX(avg_issue_event_count)::numeric, 1)", "Issues (moy.)"),
                      metric_sql("ROUND(MAX(avg_distinct_actor_count)::numeric, 1)", "Contributeurs (moy.)")],
          "order_desc": False, "row_limit": 20, "show_cell_bars": False},
         "Moyennes des 4 variables du modele pour chaque cluster."),
    ]


def setup_charts(api, datasets):
    charts = {}
    for key, title, table, viz, params, description in chart_specs():
        dataset_id = datasets[table]
        form_data = {
            "viz_type": viz,
            "datasource": f"{dataset_id}__table",
            "time_range": "No filter",
            "adhoc_filters": [],
            **params,
        }
        payload = {
            "slice_name": title,
            "viz_type": viz,
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "description": description,
            "params": json.dumps(form_data),
        }
        charts[key] = api.upsert("chart", "slice_name", title, payload)
    return charts


# ==============================================
# 4. TABLEAU DE BORD
# ==============================================

LAYOUT = [
    # (cles des graphiques, largeur sur 12, hauteur)
    (["kpi_events", "kpi_repos", "kpi_contributors", "kpi_languages"], 3, 30),
    (["hourly_activity"], 12, 60),
    (["top_languages", "language_trends"], 6, 60),
    (["growing_languages", "trending_repos"], 6, 60),
    (["top_repos", "top_contributors"], 6, 60),
    (["clusters_pie", "clusters_profiles"], 6, 55),
]


def position_json(charts, chart_uuids):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},
    }
    for index, (keys, width, height) in enumerate(LAYOUT, start=1):
        row_id = f"ROW-{index}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {
            "type": "ROW", "id": row_id, "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for key in keys:
            chart_id = f"CHART-{key}"
            position[row_id]["children"].append(chart_id)
            position[chart_id] = {
                "type": "CHART", "id": chart_id, "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {"width": width, "height": height,
                         "chartId": charts[key], "uuid": chart_uuids[key]},
            }
    return position


def native_filters(datasets, charts):
    all_charts = list(charts.values())
    language_charts = [charts[k] for k in
                       ("kpi_languages", "top_languages", "language_trends", "growing_languages")]
    return [
        {
            "id": "NATIVE_FILTER-periode",
            "name": "Periode",
            "filterType": "filter_time",
            "type": "NATIVE_FILTER",
            "targets": [{}],
            "controlValues": {},
            "defaultDataMask": {"filterState": {"value": "No filter"}, "extraFormData": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "chartsInScope": all_charts,
            "description": "Filtre les graphiques horaires sur une plage d'heures.",
        },
        {
            "id": "NATIVE_FILTER-langage",
            "name": "Langage",
            "filterType": "filter_select",
            "type": "NATIVE_FILTER",
            "targets": [{"datasetId": datasets["gold_language_stats"], "column": {"name": "language"}}],
            "controlValues": {"multiSelect": True, "enableEmptyFilter": False,
                              "searchAllOptions": False, "inverseSelection": False},
            "defaultDataMask": {"filterState": {}, "extraFormData": {}},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"],
                      "excluded": [c for c in all_charts if c not in language_charts]},
            "chartsInScope": language_charts,
            "description": "Limite les graphiques de langages aux langages choisis.",
        },
    ]


def setup_dashboard(api, datasets, charts):
    chart_uuids = {}
    for key, chart_id in charts.items():
        chart_uuids[key] = api.call("GET", f"chart/{chart_id}")["result"].get("uuid") or ""

    metadata = {
        "color_scheme": "supersetColors",
        "refresh_frequency": 0,
        "native_filter_configuration": native_filters(datasets, charts),
        "cross_filters_enabled": False,
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "label_colors": {},
        "shared_label_colors": {},
    }
    payload = {
        "dashboard_title": DASHBOARD_TITLE,
        "slug": DASHBOARD_SLUG,
        "published": True,
        "position_json": json.dumps(position_json(charts, chart_uuids)),
        "json_metadata": json.dumps(metadata),
    }
    dashboard_id = api.upsert("dashboard", "slug", DASHBOARD_SLUG, payload)

    # Rattache chaque graphique au tableau de bord.
    for chart_id in charts.values():
        api.call("PUT", f"chart/{chart_id}", json={"dashboards": [dashboard_id]})

    return dashboard_id


def main():
    api = Superset(SUPERSET_URL, SUPERSET_USER, SUPERSET_PASSWORD)
    database_id = setup_database(api)
    datasets = setup_datasets(api, database_id)
    charts = setup_charts(api, datasets)
    dashboard_id = setup_dashboard(api, datasets, charts)

    url = f"{SUPERSET_URL}/superset/dashboard/{DASHBOARD_SLUG}/"
    write_report(
        "dashboard_report.json",
        {"status": "PASS", "database_id": database_id, "datasets": datasets,
         "charts": charts, "dashboard_id": dashboard_id, "url": url},
    )
    print(f"PASS : tableau de bord disponible ({len(charts)} graphiques)")
    print("Ouvrir : http://localhost:8088/superset/dashboard/" + DASHBOARD_SLUG + "/")


if __name__ == "__main__":
    main()
