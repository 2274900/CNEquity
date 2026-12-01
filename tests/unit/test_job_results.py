"""Dashboard jobs read a command's result instead of scraping its output."""

from __future__ import annotations

import json
from datetime import date
from types import SimpleNamespace

import pytest

from cnequity.cli._shared import emit_json
from cnequity.cli.run_cmds import _run_stale_only
from cnequity.ops.job import classify, read_result


def test_emit_json_prints_as_before_and_hands_the_result_over(tmp_path, monkeypatch, capsys):
    payload = {"status": "success", "rows_written": 3, "day": "2024-06-03"}
    monkeypatch.delenv("CNE_RESULT_PATH", raising=False)
    emit_json(payload, indent=2)
    assert capsys.readouterr().out == json.dumps(payload, indent=2) + "\n"
    assert not list(tmp_path.iterdir())

    target = tmp_path / "job.result"
    monkeypatch.setenv("CNE_RESULT_PATH", str(target))
    emit_json({"status": "failed"}, indent=2)
    emit_json(payload, indent=2)
    capsys.readouterr()
    assert read_result(target) == payload, "the last result wins, as the last printed did"


def test_a_handed_over_result_outranks_whatever_was_printed_after_it():
    """A later JSON line (a library's log, a nested report) used to become the result."""
    stdout = '{"status": "success"}\n{"status": "failed", "note": "from a later print"}\n'
    assert classify("run_json", 0, [], stdout)[0] == "failed"
    assert classify("run_json", 0, [], stdout, {"status": "success"})[0] == "succeeded"


def test_an_unreadable_result_falls_back_to_the_output(tmp_path):
    broken = tmp_path / "job.result"
    broken.write_text("{not json", encoding="utf-8")
    assert read_result(broken) is None
    assert read_result(tmp_path / "missing.result") is None


def test_stale_result_records_dataset_outcome_and_actual_trading_day(tmp_path, monkeypatch):
    anchor = date(2026, 11, 24)
    plan = [{"dataset": "valuation_metrics", "priority": 0}]
    result = {
        "run_id": "run-test",
        "status": "failed",
        "results": [
            {"step": "valuation_metrics", "status": "failed", "reason_code": "source_transient"},
        ],
    }
    path = tmp_path / "job.result"
    monkeypatch.setenv("CNE_RESULT_PATH", str(path))
    monkeypatch.setattr("cnequity.cli.run_cmds.last_trading_day", lambda *a, **kw: anchor)
    monkeypatch.setattr(
        "cnequity.cli.run_cmds.stale_catchup_plan",
        lambda *a, **kw: {"daily": plan, "derived": [], "events": []},
    )
    monkeypatch.setattr("cnequity.cli.run_cmds.attach_revision_retention", lambda *a: None)
    engine = SimpleNamespace(run_job=lambda *a, **kw: result)

    with pytest.raises(SystemExit) as exit_info:
        _run_stale_only(SimpleNamespace(), engine, date(2026, 11, 25), backfill=False)

    assert exit_info.value.code == 1
    payload = read_result(path)
    assert payload["stale_plan"] == plan
    assert payload["run_id"] == "run-test"
    assert payload["status"] == "failed"
