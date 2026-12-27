"""Keep worker bookkeeping compatible with all valid task IDs."""

from sqlalchemy import Engine, inspect, text

from flowvane.core.storage.migrations import Migration


class WidenWorkerTaskIds(Migration):
    """PostgreSQL enforces varchar lengths. SQLite already accepts these identifiers."""

    description = "Allow 255-character task IDs in leases, events and idempotency records"

    def upgrade(self, engine: Engine) -> None:
        if engine.dialect.name != "postgresql":
            return
        with engine.begin() as connection:
            inspector = inspect(connection)
            for table in (
                "apflow_task_leases",
                "apflow_task_events",
                "apflow_execution_idempotency",
            ):
                if not inspector.has_table(table):
                    continue
                for column in inspector.get_columns(table):
                    length = getattr(column["type"], "length", None)
                    if column["name"] == "task_id" and length and length < 255:
                        connection.execute(
                            text(f"ALTER TABLE {table} ALTER COLUMN task_id TYPE VARCHAR(255)")
                        )

    def downgrade(self, engine: Engine) -> None:
        raise RuntimeError("Narrowing task identifiers could truncate worker history")
