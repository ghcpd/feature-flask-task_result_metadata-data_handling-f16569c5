from celery.result import AsyncResult
from flask import Blueprint
from flask import request

from . import tasks

bp = Blueprint("tasks", __name__, url_prefix="/tasks")


def _unwrap_result(raw: object) -> dict[str, object]:
    """Extract value and metadata from a TaskResult envelope, or pass through."""
    if isinstance(raw, dict) and "task_name" in raw:
        return {
            "value": raw["value"],
            "task_name": raw.get("task_name"),
            "completed_at": raw.get("completed_at"),
            "duration_ms": raw.get("duration_ms"),
        }
    return {"value": raw}


@bp.get("/result/<id>")
def result(id: str) -> dict[str, object]:
    result = AsyncResult(id)
    ready = result.ready()
    raw_value = result.get() if ready else result.result
    unwrapped = _unwrap_result(raw_value) if ready else {"value": raw_value}
    return {
        "ready": ready,
        "successful": result.successful() if ready else None,
        **unwrapped,
    }


@bp.post("/add")
def add() -> dict[str, object]:
    a = request.form.get("a", type=int)
    b = request.form.get("b", type=int)
    result = tasks.add.delay(a, b)
    return {"result_id": result.id}


@bp.post("/block")
def block() -> dict[str, object]:
    result = tasks.block.delay()
    return {"result_id": result.id}


@bp.post("/process")
def process() -> dict[str, object]:
    result = tasks.process.delay(total=request.form.get("total", type=int))
    return {"result_id": result.id}
