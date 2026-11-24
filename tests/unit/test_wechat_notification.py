import httpx
import pytest

from cnequity.ops.wechat import notify_finished


@pytest.fixture
def record(tmp_path, monkeypatch):
    monkeypatch.delenv("CNE_WECHAT_WEBHOOK_URL", raising=False)
    path = tmp_path / "config.toml"
    path.write_text(
        '[notify.wechat]\nenabled = true\n'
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
