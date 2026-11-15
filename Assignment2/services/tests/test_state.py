
import fakeredis
import pytest

from aic_common.contract import JobStatus
from aic_common.state import (
    create_job,
    get_job,
    set_job_status,
    set_job_fields,
    complete_job_with_report,
    InvalidJobTransition,
    JobNotFound,
    RedisStateError,
)


@pytest.fixture
def client():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def job(client):
    create_job(client, "job-001", "m-001")
    return client


# ---------------------------------------------------------
# Job status transitions
# ---------------------------------------------------------

def test_valid_workflow_b_transitions(job):
    assert set_job_status(job, "job-001", JobStatus.STORED) is True
    assert set_job_status(job, "job-001", JobStatus.ANALYZED) is True

    assert complete_job_with_report(
        job, "job-001", "r-001"
    ) is True

    result = get_job(job, "job-001")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"


def test_valid_workflow_a_transition(client):
    create_job(client, "job-a", "m-001")

    assert set_job_status(
        client, "job-a", JobStatus.COMPLETED
    ) is True

    assert get_job(client, "job-a")["status"] == "completed"
    
    
def test_valid_workflow_c_transitions(client):
    create_job(client, "job-c", "m-001")

    assert set_job_status(
        client, "job-c", JobStatus.ANALYZED
    ) is True

    assert complete_job_with_report(
        client, "job-c", "r-001"
    ) is True

    result = get_job(client, "job-c")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"

def test_invalid_transition_is_rejected(job):
    with pytest.raises(InvalidJobTransition):
        set_job_status(
            job, "job-001", JobStatus.FAILED_REPORT_STORAGE
        )


def test_completed_job_cannot_regress(job):
    set_job_status(job, "job-001", JobStatus.STORED)
    set_job_status(job, "job-001", JobStatus.ANALYZED)

    complete_job_with_report(job, "job-001", "r-001")

    with pytest.raises(InvalidJobTransition):
        set_job_status(job, "job-001", JobStatus.STORED)

    result = get_job(job, "job-001")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"


def test_terminal_failure_cannot_be_overwritten(job):
    set_job_status(
        job, "job-001", JobStatus.FAILED_MEASUREMENT_STORAGE
    )

    with pytest.raises(InvalidJobTransition):
        set_job_status(job, "job-001", JobStatus.STORED)


def test_repeated_transition_is_idempotent(job):
    assert set_job_status(job, "job-001", JobStatus.STORED) is True
    assert set_job_status(job, "job-001", JobStatus.STORED) is False


# ---------------------------------------------------------
# Missing jobs
# ---------------------------------------------------------

def test_missing_job_raises_error(client):
    with pytest.raises(RedisStateError):
        set_job_status(client, "job-999", JobStatus.STORED)


def test_missing_job_raises_distinct_error(client):
    with pytest.raises(JobNotFound):
        set_job_status(client, "job-999", JobStatus.ANALYZED)


def test_set_job_fields_does_not_create_missing_job(client):
    with pytest.raises(JobNotFound):
        set_job_fields(
            client, "job-999", {"report_id": "r-001"}
        )

    assert get_job(client, "job-999") == {}


# ---------------------------------------------------------
# Job field updates
# ---------------------------------------------------------

def test_set_job_fields_cannot_bypass_status_guard(job):
    with pytest.raises(ValueError):
        set_job_fields(
            job, "job-001", {"status": "completed"}
        )


def test_set_job_fields_updates_existing_job(job):
    set_job_fields(
        job, "job-001", {"report_id": "r-001"}
    )

    result = get_job(job, "job-001")

    assert result["report_id"] == "r-001"
    assert result["measurement_id"] == "m-001"


# ---------------------------------------------------------
# Report completion
# ---------------------------------------------------------

def test_complete_job_with_report(job):
    set_job_status(job, "job-001", JobStatus.ANALYZED)

    changed = complete_job_with_report(
        job, "job-001", "r-001"
    )

    assert changed is True

    result = get_job(job, "job-001")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"


def test_complete_job_with_report_is_idempotent(job):
    set_job_status(job, "job-001", JobStatus.ANALYZED)

    first = complete_job_with_report(
        job, "job-001", "r-001"
    )
    second = complete_job_with_report(
        job, "job-001", "r-001"
    )

    assert first is True
    assert second is False

    result = get_job(job, "job-001")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"


def test_failed_report_storage_can_be_retried(job):
    set_job_status(job, "job-001", JobStatus.ANALYZED)
    set_job_status(
        job, "job-001", JobStatus.FAILED_REPORT_STORAGE
    )

    changed = complete_job_with_report(
        job, "job-001", "r-001"
    )

    assert changed is True

    result = get_job(job, "job-001")
    assert result["status"] == "completed"
    assert result["report_id"] == "r-001"


def test_complete_job_with_report_rejects_missing_job(client):
    with pytest.raises(JobNotFound):
        complete_job_with_report(
            client, "job-999", "r-001"
        )


def test_complete_job_with_report_rejects_invalid_transition(job):
    with pytest.raises(InvalidJobTransition):
        complete_job_with_report(
            job, "job-001", "r-001"
        )



def test_analyzed_job_cannot_be_completed_without_report(job):
    set_job_status(job, "job-001", JobStatus.ANALYZED)

    with pytest.raises(InvalidJobTransition):
        set_job_status(
            job, "job-001", JobStatus.COMPLETED
        )

    assert get_job(job, "job-001")["status"] == "analyzed"


def test_failed_report_job_cannot_be_completed_without_report(job):
    set_job_status(job, "job-001", JobStatus.ANALYZED)
    set_job_status(
        job, "job-001", JobStatus.FAILED_REPORT_STORAGE
    )

    with pytest.raises(InvalidJobTransition):
        set_job_status(
            job, "job-001", JobStatus.COMPLETED
        )

    assert get_job(job, "job-001")["status"] == "failed_report_storage"


def test_stored_job_cannot_be_completed_directly(job):
    set_job_status(job, "job-001", JobStatus.STORED)

    with pytest.raises(InvalidJobTransition):
        set_job_status(
            job, "job-001", JobStatus.COMPLETED
        )

    assert get_job(job, "job-001")["status"] == "stored"
