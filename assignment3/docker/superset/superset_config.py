"""Superset settings for the league lab.

Adapted from paulavrahami/kafka-python-lesson @ fe0271c (superset_stack).
Every chart query goes to Cube's SQL API with Cube's cache disabled, so a
dashboard refresh after a new data batch reaches Doris/Iceberg.
"""
import os

from sqlalchemy import event
from sqlalchemy.engine import Engine

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False  # Served on loopback HTTP only.
SESSION_COOKIE_SECURE = False
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
FEATURE_FLAGS = {"GLOBAL_ASYNC_QUERIES": False, "ENABLE_TEMPLATE_PROCESSING": False}
SQLLAB_TIMEOUT = 180
SUPERSET_WEBSERVER_TIMEOUT = 180
ROW_LIMIT = 1000
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 60}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 3600}

CUBE_SQL_HOST = "cube"  # Compose service name, not localhost of this container.


@event.listens_for(Engine, "connect")
def fresh_cube_sql_session(connection, _record):
    """Disable Cube's result cache on every new Cube SQL connection."""
    if not type(connection).__module__.startswith("psycopg2"):
        return
    if connection.get_dsn_parameters().get("host") != CUBE_SQL_HOST:
        return
    previous = connection.autocommit
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute("SET cube_cache = 'no-cache'")
    finally:
        connection.autocommit = previous
