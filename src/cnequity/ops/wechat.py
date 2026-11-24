"""企业微信任务结束通知。"""

from __future__ import annotations

import logging
import os
import tomllib
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx

logger = logging.getLogger(__name__)

_TASKS = {
    "daily.full": "日更",
    "daily.group": "分组日更",
    "daily.stale": "快照补抓",
    "daily.maintain": "日更维护",
    "events.run": "事件采集",
    "init.start": "初始化",
    "init.resume": "继续初始化",
    "backfill.run": "历史回补",
    "run.retry": "重试",
    "run.retry_failed_groups": "重试失败组",
}

_STATES = {
    "complete": "成功",
    "succeeded": "成功",
    "partial": "部分完成",
    "findings": "发现问题",
    "skipped": "跳过",
    "failed": "失败",
    "error": "失败",
    "interrupted": "中断",
}


def notify_finished(record: dict, state: str, runs: list[dict]) -> None:
    """任务结果落盘后尝试发送一次，通知异常单独写入任务日志。"""
    label = _TASKS.get(record.get("op"))
    config_path = record.get("config_path")
    if label is None or not config_path:
        return
    try:
        with Path(config_path).open("rb") as file:
            settings = tomllib.load(file).get("notify", {}).get("wechat", {})
        if settings.get("enabled") is not True:
            return
        url = os.environ.get("CNE_WECHAT_WEBHOOK_URL") or settings.get("webhook_url")
        if not isinstance(url, str):
            raise ValueError("Webhook 缺失")
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or parsed.netloc != "qyapi.weixin.qq.com"
            or parsed.path != "/cgi-bin/webhook/send"
            or not parse_qs(parsed.query).get("key")
            or parsed.fragment
        ):
            raise ValueError("Webhook 无效")
        lines = [f"CNEquity {label}结束", f"结果：{_STATES.get(state, state)}"]
        params = record.get("params") or {}
        scheduled = record.get("scheduled") or {}
        session = params.get("trade_date") or scheduled.get("session")
        if session:
            lines.append(f"任务日期：{session}")
        lines.append(f"任务 ID：{record['job_id']}")
        if runs:
            lines.append(f"关联运行：{len(runs)} 次")
        content = "\n".join(lines)
        response = httpx.post(
            url,
            json={"msgtype": "text", "text": {"content": content}},
            timeout=5,
            follow_redirects=False,
        )
        response.raise_for_status()
        if response.json().get("errcode") != 0:
            raise ValueError("机器人拒绝消息")
    except Exception as exc:
        logger.warning("企业微信通知发送失败（%s）", type(exc).__name__)
