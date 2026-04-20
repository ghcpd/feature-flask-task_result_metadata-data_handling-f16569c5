import time
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timezone

from celery import shared_task
from celery import Task


@dataclass
class TaskResult:
    """Structured envelope for task results with execution metadata."""

    value: object
    task_name: str
    completed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    duration_ms: float = 0.0

    def as_dict(self) -> dict[str, object]:
        return {
            "value": self.value,
            "task_name": self.task_name,
            "completed_at": self.completed_at.isoformat(),
            "duration_ms": self.duration_ms,
        }


def _timed_result(task_name: str, start: float, value: object) -> TaskResult:
    """Wrap a task's return value with timing metadata."""
    elapsed_ms = (time.monotonic() - start) * 1000
    return TaskResult(
        value=value,
        task_name=task_name,
        duration_ms=round(elapsed_ms, 2),
    )


@shared_task(ignore_result=False)
def add(a: int, b: int) -> dict[str, object]:
    start = time.monotonic()
    result = a + b
    envelope = _timed_result("add", start, result)
    return envelope.as_dict()


@shared_task()
def block() -> dict[str, object]:
    start = time.monotonic()
    time.sleep(5)
    envelope = _timed_result("block", start, None)
    return envelope.as_dict()


@shared_task(bind=True, ignore_result=False)
def process(self: Task, total: int) -> dict[str, object]:
    start = time.monotonic()
    for i in range(total):
        self.update_state(state="PROGRESS", meta={"current": i + 1, "total": total})
        time.sleep(1)

    payload = {"current": total, "total": total}
    envelope = _timed_result("process", start, payload)
    return envelope.as_dict()
