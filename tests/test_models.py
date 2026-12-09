from datetime import datetime, timezone

from automaton.models import RunRecord, RunState


def test_run_state_starts_without_artifact_refs() -> None:
    state = RunState(input_payload={"topic": "demo"})
    assert state.ports == {}


def test_run_record_accepts_waiting_human() -> None:
    record = RunRecord(
        run_id="run-1",
        template_id="chain.demo",
        template_version="0.1.0",
        status="waiting_human",
        current_node="plan_query",
        state=RunState(input_payload={"topic": "demo"}),
        version=1,
        next_run_at=datetime(2026, 11, 5, tzinfo=timezone.utc),
    )
    assert record.status == "waiting_human"
