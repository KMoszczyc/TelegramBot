import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from filelock import FileLock


ALEMBIC_CONFIG_PATH = Path(__file__).resolve().parents[3] / "alembic.ini"
LOCK_TIMEOUT_SECONDS = 120


def migrate_database_on_startup(db_path: Path | None = None) -> Path | None:
    """Back up and apply pending Alembic revisions under a database-wide lock."""
    if db_path is None:
        from src.config.paths import DB_PATH

        db_path = DB_PATH

    db_path = Path(db_path).expanduser().resolve()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    config = Config(str(ALEMBIC_CONFIG_PATH))
    config.attributes["db_path"] = str(db_path)
    lock_path = db_path.with_name(f"{db_path.name}.migration.lock")

    with FileLock(str(lock_path), timeout=LOCK_TIMEOUT_SECONDS):
        script = ScriptDirectory.from_config(config)
        current_revision = _current_revision(db_path)
        if current_revision == script.get_current_head():
            return None

        backup_path = _backup_database(db_path) if db_path.is_file() else None
        command.upgrade(config, "head")
        return backup_path


def _current_revision(db_path: Path) -> str | None:
    if not db_path.is_file():
        return None

    with sqlite3.connect(db_path, timeout=30) as connection:
        version_table = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'alembic_version'"
        ).fetchone()
        if version_table is None:
            return None

        rows = connection.execute("SELECT version_num FROM alembic_version").fetchall()
        if len(rows) > 1:
            raise RuntimeError("Database has multiple Alembic revisions; automatic startup migration is unsafe.")
        return rows[0][0] if rows else None


def _backup_database(db_path: Path) -> Path:
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    backup_path = db_path.with_name(f"{db_path.name}.pre-migration-{timestamp}.bak")

    with sqlite3.connect(db_path, timeout=30) as source, sqlite3.connect(backup_path) as backup:
        source.backup(backup)

    return backup_path
