from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

config = context.config

db_path = config.attributes.get("db_path")
if db_path is None:
    from src.config.paths import DB_PATH

    db_path = DB_PATH

connectable = create_engine(
    URL.create("sqlite", database=str(db_path)),
    connect_args={"timeout": 30},
)

with connectable.connect() as connection:
    context.configure(
        connection=connection,
        target_metadata=None,
        render_as_batch=True,
        transactional_ddl=True,
        transaction_per_migration=True,
    )

    with context.begin_transaction():
        context.run_migrations()
