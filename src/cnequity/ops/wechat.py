"""企业微信任务结束通知。"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import tomllib

from cnequity.domain.market_time import shanghai_now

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


_DAILY_TASKS = {
    "daily.full": "日更",
    "daily.stale": "落后数据补抓",
    "daily.maintain": "日更维护",
}

_NAMES = {
    "core": "核心行情",
    "capital": "资金",
    "signals": "信号",
    "fundamentals": "基本面",
    "macro_risk": "宏观风险",
    "research": "研究数据",
    "derivatives": "衍生品",
    "intraday": "分钟行情",
    "ticks": "逐笔行情",
    "actions_sweep": "公司行动巡检",
    "instruments": "证券列表",
    "daily_bars": "股票日线",
    "index_constituents": "指数成分",
    "derive_adj_factors": "复权因子",
    "valuation_metrics": "估值指标",
    "trading_status": "交易状态",
    "fund_flow": "个股资金流向",
    "sector_fund_flow": "板块资金流向",
    "announcement_index": "公告索引",
    "regulatory_events": "监管事件",
    "news_headlines": "新闻",
    "flash_news_wire": "快讯",
    "compact": "数据发布",
    "audit": "日更审计",
    "events": "公告和新闻采集",
    "Daily group runs": "日更组检查",
    "Run audit": "运行审计",
    "Whole-lake audit": "全湖审计",
    "Freshness gate": "数据新鲜度检查",
    "Source probes": "数据源探测",
    "Source SLO": "数据源服务质量",
    "Run evidence, last 20 sessions": "近 20 个交易日运行记录核查",
    "Partition file merge": "分区文件合并",
    "Revision sweep": "未完成版本清理",
    "Lake catalog sync": "数据湖目录同步",
    "Lake catalog retention": "数据湖目录保留策略",
    "Metadata backup": "元数据备份",
    "Expiry preview": "到期清理预览",
    "Outstanding keys": "历史缺口重试",
}

_RESULT_LABELS = {
    "failed": "失败",
    "error": "失败",
    "interrupted": "中断",
    "findings": "影响验收",
    "blocked": "受阻",
    "degraded": "有缺口",
    "warning": "有告警",
    "partial": "有缺口",
    "success": "完成",
    "skipped_disabled": "未启用",
    "skipped_not_scheduled": "当日未排期",
    "skipped_locked": "因任务占用未执行",
    "skipped_non_trading_day": "非交易日未执行",
    "skipped": "跳过",
}
_ATTENTION = ("失败", "中断", "影响验收", "受阻", "有缺口", "有告警", "因任务占用未执行")
_REASONS = {
    "timeout": "上游请求超时",
    "source_transient": "数据源暂时不可用",
    "source_unavailable": "可用数据源未提供结果",
    "source_payload_invalid": "数据源返回无效数据",
    "capability_limit": "数据源无法覆盖所需范围",
    "input_unavailable": "所需输入数据不可用",
    "storage_failure": "数据写入或读取出错",
    "execution_error": "执行出错，详见任务日志",
    "source_scope_incomplete": "数据源覆盖不完整",
    "coverage_limited": "覆盖不完整",
    "input_coverage_limited": "输入数据覆盖受限",
}
_SOURCE_NAMES = {
    "eastmoney": "东方财富",
    "ths": "同花顺",
    "baostock": "BaoStock",
    "exchange": "交易所",
}


def _name(key: str) -> str:
    return _NAMES.get(key, " ".join(key.split())[:64])


def _result_label(item: dict) -> str:
    return _RESULT_LABELS.get(item.get("status"), "结果未记录")


def _daily_items(op: str, payload: dict) -> list[tuple[str, dict]]:
    if op == "daily.maintain":
        return [
            (
                f"{_name(item['check'])} · {_name(item['dataset'])}"
                if item.get("dataset")
                else _name(item["check"]),
                item,
            )
            for item in payload.get("maintenance_checks", [])
        ]
    if op == "daily.stale":
        results = {item["step"]: item for item in payload.get("results", []) if item.get("step")}
        datasets = [item["dataset"] for item in payload.get("stale_plan", [])]
        items = [(_name(dataset), results.get(dataset, {})) for dataset in datasets]
        items.extend(
            (_name(step), item)
            for step, item in results.items()
            if step not in datasets and _result_label(item) in _ATTENTION
        )
        return items
    items = [(_name(item["group"]), item) for item in payload.get("groups", [])]
    if audit := payload.get("audit"):
        # 审计的覆盖告警是检查发现的问题，不是另一个待更新的数据组。
        items.append(
            (
                _name("audit"),
                {**audit, "status": "warning"} if audit.get("status") == "degraded" else audit,
            )
        )
    if events := payload.get("events"):
        items.append((_name("events"), events))
    if not items:
        items.extend(
            (_name(item["step"]), item) for item in payload.get("results", []) if item.get("step")
        )
    return items


def _problem(name: str, item: dict) -> str:
    if item.get("check") == "Daily group runs" and item.get("groups"):
        groups = [
            f"{_name(group['group'])}（连续 {group['sessions']} 个交易日有异常）"
            if group.get("sessions")
            else f"{_name(group['group'])}（{_result_label(group)}）"
            for group in item["groups"]
        ]
        return f"• {name} · {'、'.join(groups)}"
    if item.get("check") == "Freshness gate" and item.get("exit_code") == 2:
        return f"• {name} · 现有证据不足，无法确认数据是否满足验收条件"
    if item.get("check") == "Metadata backup":
        return f"• {name} · 备份失败，原因见任务日志"
    steps = [
        step
        for step in item.get("results", [])
        if step.get("step") and _result_label(step) in _ATTENTION
    ]
    details = []
    for step in steps or [item]:
        reason = _REASONS.get(step.get("reason_code"), _result_label(step))
        if isinstance(attempts := step.get("source_outcomes"), list):
            sources = dict.fromkeys(
                _SOURCE_NAMES[attempt["source"]]
                for attempt in attempts
                if attempt.get("status") in {"failed", "error"}
                and attempt.get("source") in _SOURCE_NAMES
            )
            if sources:
                reason += f"，{'、'.join(sources)}部分采集失败"
        if step.get("unresolved_symbols"):
            reason += f"，仍有 {len(step['unresolved_symbols'])} 个标的待核对"
        if steps and (step_name := _name(step["step"])) != name:
            reason = f"{step_name}（{reason}）"
        details.append(reason)
    return f"• {name} · {'、'.join(dict.fromkeys(details))}"


def _timing(record: dict) -> str | None:
    if not record.get("started_at") or not record.get("finished_at"):
        return None
    start, end = (
        shanghai_now(datetime.fromisoformat(record[key])) for key in ("started_at", "finished_at")
    )
    hours, minutes = divmod(max(0, int((end - start).total_seconds())) // 60, 60)
    duration = (
        f"{hours} 小时 {minutes} 分" if hours else f"{minutes} 分" if minutes else "不足 1 分钟"
    )
    end_format = "%H:%M" if start.date() == end.date() else "%m-%d %H:%M"
    return f"北京时间 {start:%H:%M}–{end:{end_format}} · 耗时 {duration}"


def _daily_content(record: dict, state: str, runs: list[dict]) -> str:
    op = record["op"]
    params = record.get("params") or {}
    scheduled = record.get("scheduled") or {}
    summary = (record.get("result") or {}).get("summary")
    payload = summary if isinstance(summary, dict) else {}
    session = payload.get("anchor") or params.get("trade_date") or scheduled.get("session")
    items = _daily_items(op, payload)
    if not items and op != "daily.maintain":
        items = [
            (_name(run["job_name"].removeprefix("daily:")), run)
            for run in runs
            if run.get("job_name")
        ]
    by_status: dict[str, list[str]] = {}
    for name, item in items:
        label = _result_label(item)
        if op == "daily.stale" and label == "完成":
            label = "已补抓" if item.get("rows_written", 0) > 0 else "补抓执行完成，补齐情况待核对"
        by_status.setdefault(label, []).append(name)

    status = {
        "nothing_stale": "无待补数据",
        "skipped_non_trading_day": "非交易日，未运行",
    }.get(payload.get("status"), _STATES.get(state, state))
    if status == "成功":
        status = "完成"
    if state != "interrupted" and status not in {"无待补数据", "非交易日，未运行"}:
        if by_status.get("影响验收"):
            status = "发现问题"
        elif by_status.get("失败"):
            status = "失败"
        elif status == "完成" and (by_status.get("有缺口") or by_status.get("受阻")):
            status = "部分完成"
        elif status == "完成" and (by_status.get("有告警") or by_status.get("因任务占用未执行")):
            status = "完成，有告警"
    if status == "失败" and (failed := by_status.get("失败")):
        status = f"{failed[0]}失败" + (f"等 {len(failed)} 项" if len(failed) > 1 else "")
    task = _DAILY_TASKS[op]
    if op == "daily.stale" and params.get("snapshots_only"):
        task = "晚间快照补抓" if scheduled.get("job") == "stale" else "快照补抓"
    title = f"CNEquity {task}｜{status}"
    if session:
        title += f"｜交易日 {session}"
    body = []
    groups = payload.get("groups", [])
    if groups:
        skipped = sum(str(group.get("status", "")).startswith("skipped") for group in groups)
        completed = sum(group.get("status") == "success" for group in groups)
        body.append(
            f"数据组 · {len(groups) - skipped} 组已执行，{completed} 组完成，{skipped} 组未执行"
        )
    problem_lines = [
        _problem(name, item)
        for label in _ATTENTION
        for name, item in items
        if _result_label(item) == label
    ]
    if problem_lines:
        body.extend(["", "需要关注", *problem_lines])
    if items:
        body.extend(["", "各项结果"])
        order = dict.fromkeys((*_ATTENTION, "完成", *_RESULT_LABELS.values(), *by_status))
        for label in order:
            names = by_status.get(label, [])
            for start in range(0, len(names), 6):
                body.append(f"{label} · {'、'.join(names[start : start + 6])}")
        if events := payload.get("events"):
            feeds = dict.fromkeys(
                _name(step["step"])
                for step in events.get("results", [])
                if step.get("step")
                in {"announcement_index", "regulatory_events", "news_headlines", "flash_news_wire"}
                and step.get("status") == "success"
            )
            if feeds:
                body.append(f"采集步骤完成 · {'、'.join(feeds)}")
    elif payload.get("status") not in {"nothing_stale", "skipped_non_trading_day"}:
        body.extend(["", "分项结果未记录，请查看任务日志。"])
    footer = ["", _timing(record), f"运维控制台任务记录 · 任务 ID：{record['job_id']}"]
    return _bounded_message(title, body, [line for line in footer if line is not None])


def _bounded_message(title: str, body: list[str], footer: list[str]) -> str:
    # 先保留结论和定位信息，按完整行省略过长的明细。
    notice = "部分明细已省略，完整结果见任务记录。"
    content = "\n".join([title, *body, *footer])
    if len(content.encode("utf-8")) <= 2048:
        return content
    budget = 2048 - len("\n".join([title, notice, *footer]).encode("utf-8"))
    kept = []
    for line in body:
        size = 1 + len(line.encode("utf-8"))
        if size <= budget:
            kept.append(line)
            budget -= size
    return "\n".join([title, *kept, notice, *footer])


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
        if record["op"] in _DAILY_TASKS:
            content = _daily_content(record, state, runs)
        else:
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
