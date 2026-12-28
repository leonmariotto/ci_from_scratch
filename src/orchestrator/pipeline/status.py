"""Lifecycle states and the subsets allowed at initialization."""

from enum import StrEnum
from typing import Literal


class PipelineStatus(StrEnum):
    QUEUED = "Queued"
    RUNNING = "Running"
    CANCELLING = "Cancelling"
    FAILED = "Failed"
    CANCELLED = "Cancelled"
    TIMED_OUT = "TimedOut"
    SUCCESS = "Success"


class JobStatus(StrEnum):
    PENDING = "Pending"
    QUEUED = "Queued"
    RUNNING = "Running"
    SUCCESS = "Success"
    FAILED = "Failed"
    TIMED_OUT = "TimedOut"
    SKIPPED = "Skipped"
    CANCELLED = "Cancelled"


type InitialPipelineStatus = Literal[
    PipelineStatus.QUEUED, PipelineStatus.FAILED
]
type InitialJobStatus = Literal[
    JobStatus.PENDING, JobStatus.QUEUED, JobStatus.SKIPPED
]
