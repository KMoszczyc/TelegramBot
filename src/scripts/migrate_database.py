from src.config.paths import DB_PATH
from src.models.db.migration_runner import migrate_database_on_startup


def main() -> None:
    backup_path = migrate_database_on_startup(DB_PATH)
    if backup_path is None:
        print("Alembic startup migration completed; no backup was needed.")
    else:
        print(f"Alembic startup migration completed. Database backup: {backup_path}")


if __name__ == "__main__":
    main()
