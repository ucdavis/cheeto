from datetime import datetime
from typing import Literal

import pymongo
from beanie import Document
from pymongo import IndexModel

TaskState = Literal['running', 'success', 'failure']

# Longest stored `TaskStatus.error`.
TASK_ERROR_MAX = 500


class TaskStatus(Document):
    """The last run of one daemon task, for the `/status` routes of the
    REST API. One document for each (task, sitename), written by
    `daemon.tasks.run_op` when a run starts and when it ends. `History`
    and `celery_taskmeta` keep the record of every run; this is only the
    current state.

    `task` is a key of `constants.TASK_SPECS`. `sitename` is the argument
    of a per-site task and `''` for the others. It is a name and not a
    `Link`: a task can run (and fail) for a name that is not a site.

    A plain `Document`, not a `BaseDocument`: the rows are written with
    raw updates, which never run the `updated_at` hook.

    What the fields can and cannot say:
    - A start overwrites `state` with `running`; the result of the last
      FINISHED run is `consecutive_failures` (0 after a success).
    - A run killed by the hard time limit leaves `running` behind, and a
      task that never starts (no worker, no beat, no broker) writes
      nothing. Judge a task by the age of `last_success_at`.
    - `error` is the text of the exception, cut to `TASK_ERROR_MAX`. It
      was not written for a reader outside the team (it can hold a command
      line, or a URL with a key): the API gives `error_type` only.
    - The datetimes are stored in UTC and come back naive.
    """

    task: str
    sitename: str = ''

    state: TaskState = 'running'
    started_at: datetime | None = None
    finished_at: datetime | None = None
    # Seconds, of the last finished run.
    duration: float | None = None

    last_success_at: datetime | None = None
    last_failure_at: datetime | None = None
    consecutive_failures: int = 0
    error_type: str | None = None
    error: str | None = None

    # The celery worker (`cheeto-hub@host`) and task id of the last start.
    worker: str | None = None
    task_id: str | None = None

    class Settings:
        name = 'task_status'
        indexes = [
            IndexModel(
                [('task', pymongo.ASCENDING),
                 ('sitename', pymongo.ASCENDING)],
                unique=True,
            ),
        ]
