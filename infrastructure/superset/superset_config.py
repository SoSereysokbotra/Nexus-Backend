"""Superset configuration for the `bi` profile (M6, spec §15.2).

Loaded through SUPERSET_CONFIG_PATH. Required values come from the environment; when a
required value is empty, Superset refuses to start with a clear error. Compose keeps defaults
(`${VAR:-}`) so the other profiles still work when these keys are not in `.env`.
"""

from __future__ import annotations

import os
from urllib.parse import quote

from superset.config import TALISMAN_CONFIG as _BASE_TALISMAN_CONFIG


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is empty; set it in .env (copy .env.example)")
    return value


SECRET_KEY = _required("SUPERSET_SECRET_KEY")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{quote(_required('SUPERSET_DB_PASSWORD'), safe='')}@superset-db:5432/superset"
)

# No Redis and no Celery worker. Queries are synchronous; alerts/reports, thumbnails and
# async queries stay off (the 6.1.0 defaults for these flags are already false; set them
# explicitly so an image upgrade cannot turn them on silently).
CELERY_CONFIG = None
FEATURE_FLAGS = {
    "ALERT_REPORTS": False,
    "ALERTS_ATTACH_REPORTS": False,
    "ENABLE_DASHBOARD_SCREENSHOT_ENDPOINTS": False,
    "GLOBAL_ASYNC_QUERIES": False,
    "PLAYWRIGHT_REPORTS_AND_THUMBNAILS": False,
    "THUMBNAILS": False,
}

# Telemetry: 6.1.0 has no backend telemetry switch in config.py. Its Scarf pixel is a
# frontend component (`SCARF_ANALYTICS` is a webpack build-time value; compose also sets
# it to false for future image builds). Remove the Scarf hosts from the production CSP so
# the browser blocks the pixel in the prebuilt official image too.
TALISMAN_CONFIG = {
    **_BASE_TALISMAN_CONFIG,
    "content_security_policy": {
        **_BASE_TALISMAN_CONFIG["content_security_policy"],
        "img-src": [
            source for source in _BASE_TALISMAN_CONFIG["content_security_policy"]["img-src"] if "scarf.sh" not in source
        ],
    },
}
