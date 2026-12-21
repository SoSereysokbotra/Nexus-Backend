"""Create Superset users, the Gold connection, the analyst role and the example dashboard.

Runs inside the one-shot `superset-init` service after `superset db upgrade` and
`superset init`. Idempotent: users and passwords are updated from .env, existing
database/dataset/chart records are kept, and the dashboard is overwritten from Git.

The Trino Gold database record is created before the import. In Superset 6.1.0,
``superset import-dashboards`` connects to the target database while importing a database
record (``add_permissions`` lists catalogs and schemas), and that connection error is not
caught. Creating the record first makes the importer return the existing record without
connecting. Dataset import still calls ``has_table``, but Superset catches and logs that
error, so the import works while Trino is down.
"""

from __future__ import annotations

import io
import json
import os
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID

import yaml
from flask import current_app, g
from werkzeug.security import generate_password_hash

if TYPE_CHECKING:
    from superset.models.core import Database

ASSETS = Path(__file__).resolve().parent / "assets"
BUNDLE_ROOT = "nexus-superset"
ADMIN = "admin"
ANALYST = "analyst"
ADMIN_EMAIL = "admin@nexus.local"
ANALYST_EMAIL = "analyst@nexus.local"


def _hash_password(password: str) -> str:
    return generate_password_hash(
        password=password,
        method=current_app.config.get("FAB_PASSWORD_HASH_METHOD", "scrypt"),
        salt_length=current_app.config.get("FAB_PASSWORD_HASH_SALT_LENGTH", 16),
    )


def ensure_user(username: str, role_name: str, password: str, first_name: str, last_name: str, email: str) -> None:
    from superset import security_manager

    role = security_manager.find_role(role_name)
    if role is None:
        raise RuntimeError(f"role {role_name!r} is missing; did `superset init` finish?")
    user = security_manager.find_user(username=username)
    if user is None:
        created = security_manager.add_user(
            username=username,
            first_name=first_name,
            last_name=last_name,
            email=email,
            role=role,
            password=password,
        )
        if not created:
            raise RuntimeError(f"could not create user {username!r}")
        return
    user.first_name = first_name
    user.last_name = last_name
    user.email = email
    user.active = True
    user.roles = [role]
    user.password = _hash_password(password)
    if security_manager.update_user(user) is False:
        raise RuntimeError(f"could not update user {username!r}")


def ensure_database() -> Database:
    from superset import db
    from superset.models.core import Database

    config = yaml.safe_load((ASSETS / "databases" / "trino_gold.yaml").read_text(encoding="utf-8"))
    database_uuid = UUID(config["uuid"])
    database = db.session.query(Database).filter_by(uuid=database_uuid).first()
    if database is not None:
        return database
    by_name = db.session.query(Database).filter_by(database_name=config["database_name"]).first()
    if by_name is not None:
        raise RuntimeError(
            f"database {config['database_name']!r} already exists with uuid {by_name.uuid}; "
            f"expected {database_uuid}. Reset the Superset metadata database first."
        )
    database = Database(
        database_name=config["database_name"],
        uuid=database_uuid,
        cache_timeout=config.get("cache_timeout"),
        expose_in_sqllab=bool(config.get("expose_in_sqllab", False)),
        allow_run_async=bool(config.get("allow_run_async", False)),
        allow_file_upload=bool(config.get("allow_file_upload", config.get("allow_csv_upload", False))),
        allow_ctas=bool(config.get("allow_ctas", False)),
        allow_cvas=bool(config.get("allow_cvas", False)),
        allow_dml=bool(config.get("allow_dml", False)),
        impersonate_user=bool(config.get("impersonate_user", False)),
        extra=json.dumps(config.get("extra") or {}),
    )
    database.set_sqlalchemy_uri(config["sqlalchemy_uri"])
    db.session.add(database)
    db.session.commit()
    return database


def bundle_contents() -> dict[str, str]:
    """Build the v1 import ZIP in memory with one top folder and return its file contents."""
    from superset.commands.importers.v1.utils import get_contents_from_bundle

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as bundle:
        for path in sorted(ASSETS.rglob("*.yaml")):
            name = f"{BUNDLE_ROOT}/{path.relative_to(ASSETS).as_posix()}"
            bundle.writestr(name, path.read_text(encoding="utf-8"))
    with zipfile.ZipFile(io.BytesIO(buffer.getvalue())) as bundle:
        return get_contents_from_bundle(bundle)


def ensure_analyst_role(database: Database) -> None:
    from superset import db, security_manager

    gamma = security_manager.find_role("Gamma")
    if gamma is None:
        raise RuntimeError("role 'Gamma' is missing; did `superset init` finish?")
    role = security_manager.find_role(ANALYST)
    if role is None:
        role = security_manager.add_role(ANALYST)
        if role is None:
            raise RuntimeError("could not create role 'analyst'")
    database_permission = security_manager.find_permission_view_menu("database_access", database.perm)
    if database_permission is None:
        database_permission = security_manager.add_permission_view_menu("database_access", database.perm)
    if database_permission is None:
        raise RuntimeError(f"could not create database_access permission for {database.perm!r}")
    permissions = list(gamma.permissions)
    if database_permission not in permissions:
        permissions.append(database_permission)
    role.permissions = permissions
    db.session.commit()


def main() -> None:
    admin_password = os.environ.get("SUPERSET_ADMIN_PASSWORD", "").strip()
    analyst_password = os.environ.get("SUPERSET_ANALYST_PASSWORD", "").strip()
    if not admin_password or not analyst_password:
        raise RuntimeError(
            "SUPERSET_ADMIN_PASSWORD and SUPERSET_ANALYST_PASSWORD must be set in .env (copy .env.example)"
        )

    from superset import security_manager
    from superset.app import create_app

    app = create_app()
    from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand

    with app.app_context():
        ensure_user(ADMIN, "Admin", admin_password, "Superset", "Admin", ADMIN_EMAIL)
        database = ensure_database()

        admin = security_manager.find_user(username=ADMIN)
        if admin is None:
            raise RuntimeError("admin user is missing after creation")
        g.user = admin
        ImportDashboardsCommand(bundle_contents(), overwrite=True).run()

        database = ensure_database()
        ensure_analyst_role(database)
        ensure_user(ANALYST, ANALYST, analyst_password, "Nexus", "Analyst", ANALYST_EMAIL)
        g.user = None


if __name__ == "__main__":
    main()
