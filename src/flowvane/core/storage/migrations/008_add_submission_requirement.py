"""Keep service-created drafts out of the legacy worker queue."""

from sqlalchemy import Engine, inspect, text

from flowvane.core.storage.migrations import Migration
from flowvane.core.storage.sqlalchemy.models import TASK_TABLE_NAME, SubmissionReceipt


class AddSubmissionRequirement(Migration):
    """Preserve plain pending jobs and recognize old drafts with service provenance."""

    description = "Distinguish service drafts from legacy worker jobs"

    def upgrade(self, engine: Engine) -> None:
        inspector = inspect(engine)
        if not inspector.has_table(TASK_TABLE_NAME):
            return
        columns = {column["name"] for column in inspector.get_columns(TASK_TABLE_NAME)}
        evidence: list[str] = []
        if "execution_identity" in columns:
            evidence.append(
                "execution_identity IS NOT NULL AND CAST(execution_identity AS TEXT) <> 'null'"
            )
        if inspector.has_table(SubmissionReceipt.__tablename__):
            for field in ("id", "root_task_id"):
                key = (
                    f"receipt ->> '{field}'"
                    if engine.dialect.name == "postgresql"
                    else f"json_extract(receipt, '$.{field}')"
                )
                evidence.append(f"id IN (SELECT {key} FROM {SubmissionReceipt.__tablename__})")
        with engine.begin() as connection:
            if "requires_submission" not in columns:
                connection.execute(
                    text(f"ALTER TABLE {TASK_TABLE_NAME} ADD COLUMN requires_submission BOOLEAN")
                )
            # Historical unauthenticated drafts without receipts have no distinguishing data.
            if evidence and {"parent_id", "status", "origin_type"} <= columns:
                connection.execute(
                    text(
                        f"UPDATE {TASK_TABLE_NAME} SET requires_submission = TRUE "
                        "WHERE requires_submission IS NULL AND parent_id IS NULL AND status = 'pending' "
                        "AND (origin_type IS NULL OR origin_type <> 'scheduled_run') "
                        f"AND ({' OR '.join(evidence)})"
                    )
                )

    def downgrade(self, engine: Engine) -> None:
        raise RuntimeError("Removing admission markers would expose drafts to worker polling")
