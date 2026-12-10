"""Task lifecycle states shared by orchestration and storage."""


class TaskStatus:
    """
    Task status constants

    These constants represent the possible states of a task during its lifecycle.
    Use these constants instead of magic strings to ensure type safety and consistency.
    """

    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    BLOCKED = "blocked"
    CANCELLED = "cancelled"

    @classmethod
    def is_terminal(cls, status: str | None) -> bool:
        """
        Check if a status is terminal (task cannot transition from this state)

        Args:
            status: Task status string

        Returns:
            True if status is terminal (completed, failed, blocked, or cancelled)
        """
        return status in (cls.COMPLETED, cls.FAILED, cls.BLOCKED, cls.CANCELLED)

    @classmethod
    def is_active(cls, status: str) -> bool:
        """
        Check if a status represents an active task

        Args:
            status: Task status string

        Returns:
            True if status is pending or in_progress
        """
        return status in (cls.PENDING, cls.IN_PROGRESS)
