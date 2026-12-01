import httpx
import pytest

from cnequity.ops.wechat import notify_finished


@pytest.fixture
def record(tmp_path, monkeypatch):
    monkeypatch.delenv("CNE_WECHAT_WEBHOOK_URL", raising=False)
    path = tmp_path / "config.toml"
    path.write_text(
        "[notify.wechat]\nenabled = true\n"
        'webhook_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=mock"\n',
        encoding="utf-8",
    )
    return {
        "op": "daily.full",
        "config_path": str(path),
        "job_id": "job-test",
        "scheduled": {"session": "2026-11-24"},
    }


def test_finish_sends_one_summary_with_environment_override(record, monkeypatch):
    sent = []
    url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=override"
    monkeypatch.setenv("CNE_WECHAT_WEBHOOK_URL", url)

    def post(url, **kwargs):
        sent.append((url, kwargs))
        return httpx.Response(200, json={"errcode": 0}, request=httpx.Request("POST", url))

    monkeypatch.setattr("cnequity.ops.wechat.httpx.post", post)
    notify_finished(record, "partial", [{}])
    assert len(sent) == 1
    actual_url, options = sent[0]
    assert actual_url == url
    assert options["follow_redirects"] is False
    content = options["json"]["text"]["content"]
    assert "部分完成" in content and "2026-11-24" in content and "job-test" in content
    assert "override" not in content


def test_notification_failure_keeps_webhook_out_of_log(record, monkeypatch, caplog):
    def post(*args, **kwargs):
        raise httpx.ConnectError("secret key in error")

    monkeypatch.setattr("cnequity.ops.wechat.httpx.post", post)
    notify_finished(record, "failed", [])
    assert "ConnectError" in caplog.text
    assert "secret key" not in caplog.text


@pytest.mark.parametrize("op,enabled", [("daily.full", False), ("check.audit", True)])
def test_disabled_or_unrelated_operation_does_not_send(record, monkeypatch, op, enabled):
    record["op"] = op
    if not enabled:
        from pathlib import Path

        Path(record["config_path"]).write_text("[notify.wechat]\nenabled = false\n")

    def post(*args, **kwargs):
        pytest.fail("不应发送通知")

    monkeypatch.setattr("cnequity.ops.wechat.httpx.post", post)
    notify_finished(record, "complete", [])


@pytest.fixture
def messages(monkeypatch):
    sent = []

    def post(url, *, json, **kwargs):
        sent.append(json["text"]["content"])
        return httpx.Response(200, json={"errcode": 0}, request=httpx.Request("POST", url))

    monkeypatch.setattr("cnequity.ops.wechat.httpx.post", post)
    return sent


def test_daily_prioritizes_failed_event_and_explains_coverage_and_skips(record, messages):
    record.update(
        started_at="2026-11-24T09:30:00+00:00",
        finished_at="2026-11-24T10:32:00+00:00",
        result={
            "summary": {
                "groups": [
                    {
                        "group": "core",
                        "status": "degraded",
                        "results": [
                            {
                                "step": "daily_bars",
                                "status": "warning",
                                "reason_code": "source_scope_incomplete",
                                "unresolved_symbols": ["000001.SZ"],
                                "source_outcomes": [{"source": "eastmoney", "status": "failed"}],
                            },
                        ],
                    },
                    {"group": "capital", "status": "success", "rows_written": 90000},
                    {"group": "ticks", "status": "skipped_disabled"},
                    {"group": "actions_sweep", "status": "skipped_not_scheduled"},
                ],
                "events": {
                    "status": "failed",
                    "results": [
                        {
                            "step": "announcement_index",
                            "status": "failed",
                            "reason_code": "timeout",
                        },
                    ],
                },
                "audit": {"status": "success"},
            }
        },
    )
    notify_finished(record, "failed", [])
    (content,) = messages
    assert "公告和新闻采集" in content.splitlines()[0]
    assert "公告索引" in content and "超时" in content
    assert "股票日线" in content and "数据源覆盖不完整" in content
    assert "东方财富部分采集失败" in content
    assert "1 个标的" in content
    assert "完成 · 资金、日更审计" in content
    assert "未启用 · 逐笔行情" in content
    assert "当日未排期 · 公司行动巡检" in content
    assert "17:30–18:32" in content and "1 小时 2 分" in content
    assert "90000" not in content


@pytest.mark.parametrize(
    ("plan", "state", "expected"),
    [
        ({"status": "nothing_stale"}, "skipped", "无待补数据"),
        ({"status": "skipped_non_trading_day"}, "skipped", "非交易日"),
        (
            {
                "stale_plan": [{"dataset": "valuation_metrics"}],
                "results": [{"step": "valuation_metrics", "status": "success", "rows_written": 0}],
            },
            "succeeded",
            "补齐情况待核对 · 估值指标",
        ),
        (
            {
                "stale_plan": [{"dataset": "daily_bars"}, {"dataset": "valuation_metrics"}],
                "results": [
                    {"step": "daily_bars", "status": "success", "rows_written": 10},
                    {
                        "step": "valuation_metrics",
                        "status": "warning",
                        "reason_code": "coverage_limited",
                    },
                ],
            },
            "partial",
            "估值指标 · 覆盖不完整",
        ),
    ],
)
def test_stale_reports_reason_or_dataset_outcome(record, messages, plan, state, expected):
    record.update(op="daily.stale", result={"summary": plan})
    notify_finished(record, state, [])
    assert expected in messages[0]
    if state == "partial":
        assert "已补抓 · 股票日线" in messages[0]


def test_maintenance_reports_gate_failures_separately_from_observations(record, messages):
    record.update(
        op="daily.maintain",
        result={
            "summary": {
                "maintenance_checks": [
                    {"check": "Freshness gate", "status": "findings", "exit_code": 2},
                    {
                        "check": "Daily group runs",
                        "status": "findings",
                        "groups": [{"group": "core", "status": "failed"}],
                    },
                    {"check": "Source probes", "status": "warning"},
                    {"check": "Metadata backup", "status": "success"},
                ]
            }
        },
    )
    notify_finished(record, "findings", [])
    (content,) = messages
    assert "影响验收 · 数据新鲜度检查、日更组检查" in content
    assert "现有证据不足" in content and "核心行情（失败）" in content
    assert "有告警 · 数据源探测" in content
    assert "完成 · 元数据备份" in content


def test_long_notice_preserves_failure_and_task_id(record, messages):
    record["result"] = {
        "summary": {
            "groups": [{"group": f"自定义数据组{i}", "status": "success"} for i in range(200)],
            "events": {"status": "failed", "error": "https://private.example/?key=secret"},
        }
    }
    notify_finished(record, "failed", [])
    (content,) = messages
    assert len(content.encode("utf-8")) <= 2048
    assert "公告和新闻采集" in content and "失败" in content
    assert "省略" in content and "job-test" in content
    assert "secret" not in content


def test_successful_daily_lists_only_executed_event_feeds(record, messages):
    record["result"] = {
        "summary": {
            "groups": [{"group": "core", "status": "success"}],
            "audit": {"status": "success"},
            "events": {
                "status": "success",
                "results": [
                    {"step": "announcement_index", "status": "success"},
                    {"step": "flash_news_wire", "status": "skipped"},
                ],
            },
        }
    }
    notify_finished(record, "succeeded", [])
    (content,) = messages
    assert "日更｜完成" in content.splitlines()[0]
    assert "1 组已执行，1 组完成" in content
    assert "完成 · 核心行情、日更审计、公告和新闻采集" in content
    assert "采集步骤完成 · 公告索引" in content
    assert "快讯" not in content
    assert "需要关注" not in content
