import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "changeme")
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SQLALCHEMY_DATABASE_URI",
    "postgresql+psycopg2://airflow:airflow@postgres:5432/superset",
)

WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False

FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
    "EMBEDDABLE_CHARTS": True,
}