from airflow_template.core.runtime import build_batch_id


def test_batch_id_is_deterministic() -> None:
    run_id = "scheduled__2026-03-24T02:00:00+09:00"
    assert build_batch_id("n001", run_id) == build_batch_id("n001", run_id)


def test_batch_id_changes_when_run_changes() -> None:
    first = build_batch_id("n001", "manual__2026-03-24T00:00:00+09:00")
    second = build_batch_id("n001", "manual__2026-03-25T00:00:00+09:00")
    assert first != second
