"""Standalone Enterprise WeChat (WeCom) two-way interactive bot for Komari Monitor.

Features:
- Auto-synced bottom custom menu (`节点总览` / `监控工具` -> `离线节点`、`高负载排行`、`延迟监测`、`告警日志` / `快捷帮助`)
- Native WeCom `textcard` cards with clear visual hierarchy (zero wrapping ASCII bars)
- Direct Chinese commands in WeChat:
  - `总览` / `节点` / `列表`: all nodes online/offline status + live CPU/RAM %
  - `1` / `看 1` / `<节点名>`: full telemetry card (CPU, RAM, Swap, Disk, Load, Speed, Traffic, Connections, Uptime)
  - `离线`: offline/disconnected nodes only
  - `排行` / `负载`: top nodes ranked by CPU & RAM usage
  - `延迟` / `延迟 1`: Ping tasks & 1h average latency / loss
  - `流量 1`: monthly traffic usage & quota (or live cumulative traffic)
  - `日志`: recent Komari system & alert logs
  - `静音 1` / `恢复 1`: disable / enable offline alert notification for node #1
  - `菜单`: re-sync WeCom bottom menu
- Built-in Komari Webhook receiver (`POST /api/komari/webhook`) that formats incoming
  Komari alerts into sleek WeCom `textcard` cards with clickable node quick-index!
"""

from __future__ import annotations

import hashlib
import html
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, Union

import requests
from flask import Flask, Response, jsonify, request

import wecom_crypto
from komari_client import KomariClient

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s [komari-wecom-bot] %(message)s",
)
logger = logging.getLogger("komari_wecom_bot")

app = Flask(__name__)

# =============================================================================
# Configuration
# =============================================================================

KOMARI_BASE_URL = os.getenv("KOMARI_BASE_URL", "http://komari:25774").rstrip("/")
KOMARI_PUBLIC_URL = os.getenv("KOMARI_PUBLIC_URL", "").strip().rstrip("/")
KOMARI_API_KEY = os.getenv("KOMARI_API_KEY", "").strip()
KOMARI_USERNAME = os.getenv("KOMARI_USERNAME", "").strip()
KOMARI_PASSWORD = os.getenv("KOMARI_PASSWORD", "")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()

WECOM_CORPID = os.getenv("WECOM_CORPID", "").strip()
WECOM_CORPSECRET = os.getenv("WECOM_CORPSECRET", "").strip()
WECOM_AGENTID = int(os.getenv("WECOM_AGENTID", "0") or 0)
WECOM_TOKEN = os.getenv("WECOM_TOKEN", "").strip()
WECOM_ENCODING_AES_KEY = os.getenv("WECOM_ENCODING_AES_KEY", "").strip()
WECOM_PROXY_URL = (os.getenv("WECOM_PROXY_URL", "https://qyapi.weixin.qq.com").strip() or "https://qyapi.weixin.qq.com").rstrip("/")
WECOM_TOUSER = os.getenv("WECOM_TOUSER", "@all").strip() or "@all"
WECOM_ALLOWED_USERS = os.getenv("WECOM_ALLOWED_USERS", "").strip()

WECOM_TEXT_MAX_BYTES = 1900
WECOM_CARD_DESC_MAX_BYTES = 500

komari = KomariClient(
    base_url=KOMARI_BASE_URL,
    api_key=KOMARI_API_KEY,
    username=KOMARI_USERNAME,
    password=KOMARI_PASSWORD,
)

_LOCK = threading.RLock()
_TOKEN_CACHE: Dict[str, Tuple[str, float]] = {}
_SEEN_MSGS: OrderedDict[str, float] = OrderedDict()


# =============================================================================
# Formatting Helpers & Card Model
# =============================================================================


@dataclass
class CardReply:
    title: str
    gray: str = ""
    lines: Tuple[str, ...] = ()
    highlight: str = ""
    url: str = ""
    btntxt: str = "打开 Komari"

    def to_plain_text(self) -> str:
        parts = [self.title]
        if self.gray:
            parts.append(self.gray)
        if self.lines:
            parts.append("\n".join(self.lines))
        if self.highlight:
            parts.append(self.highlight)
        return "\n\n".join(p for p in parts if p)

    def to_card_description(self) -> Optional[str]:
        chunks: List[str] = []
        if self.gray:
            chunks.append(f'<div class="gray">{html.escape(self.gray)}</div>')
        if self.lines:
            inner = "<br>".join(html.escape(ln) for ln in self.lines)
            chunks.append(f'<div class="normal">{inner}</div>')
        if self.highlight:
            chunks.append(f'<div class="highlight">{html.escape(self.highlight)}</div>')
        desc = "".join(chunks) or f'<div class="normal">{html.escape(self.title)}</div>'
        if len(desc.encode("utf-8")) > WECOM_CARD_DESC_MAX_BYTES:
            return None
        return desc


ReplyPayload = Union[str, CardReply]


def _fmt_bytes(num: Any) -> str:
    try:
        n = float(num or 0)
    except (TypeError, ValueError):
        return "0 B"
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if abs(n) < 1024.0:
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024.0
    return f"{n:.1f}EB"


def _fmt_speed(bps: Any) -> str:
    return f"{_fmt_bytes(bps)}/s"


def _fmt_uptime(secs: Any) -> str:
    try:
        s = max(0, int(secs or 0))
    except (TypeError, ValueError):
        return "-"
    days, rem = divmod(s, 86400)
    hours, rem = divmod(rem, 3600)
    mins, _ = divmod(rem, 60)
    if days > 0:
        return f"{days}天{hours}小时"
    if hours > 0:
        return f"{hours}小时{mins}分"
    return f"{mins}分钟"


def _node_display_name(entry: Dict[str, Any]) -> str:
    node = entry.get("node") or {}
    region = str(node.get("region") or "").strip()
    name = str(node.get("name") or entry.get("uuid") or "未知节点").strip()
    return f"{region} {name}".strip() if region else name


def _default_card_url(uuid: str = "") -> str:
    if KOMARI_PUBLIC_URL:
        return f"{KOMARI_PUBLIC_URL}/instance/{uuid}" if uuid else KOMARI_PUBLIC_URL
    return "https://work.weixin.qq.com"


# =============================================================================
# WeCom Outbound Sender & Bottom Custom Menu
# =============================================================================


def _truncate_utf8(text: str, max_bytes: int = WECOM_TEXT_MAX_BYTES) -> str:
    raw = str(text or "").encode("utf-8")
    if len(raw) <= max_bytes:
        return str(text or "")
    suffix = "\n…(内容过长已截断)".encode("utf-8")
    return raw[: max(64, max_bytes - len(suffix))].decode("utf-8", errors="ignore") + suffix.decode("utf-8")


def _get_wecom_access_token() -> str:
    if not (WECOM_CORPID and WECOM_CORPSECRET and WECOM_AGENTID):
        raise RuntimeError("请配置 WECOM_CORPID / WECOM_CORPSECRET / WECOM_AGENTID")
    cache_key = hashlib.sha256(f"{WECOM_PROXY_URL}:{WECOM_CORPID}:{WECOM_CORPSECRET}".encode()).hexdigest()[:16]
    now = time.time()
    cached = _TOKEN_CACHE.get(cache_key)
    if cached and cached[1] > now:
        return cached[0]
    r = requests.get(
        f"{WECOM_PROXY_URL}/cgi-bin/gettoken",
        params={"corpid": WECOM_CORPID, "corpsecret": WECOM_CORPSECRET},
        timeout=15,
    )
    r.raise_for_status()
    data = r.json()
    if data.get("errcode", 0) != 0 or not data.get("access_token"):
        raise RuntimeError(f"获取企业微信 token 失败: {data}")
    token = str(data["access_token"])
    _TOKEN_CACHE[cache_key] = (token, now + max(60, int(data.get("expires_in", 7200)) - 120))
    return token


def _post_wecom_message(body: Dict[str, Any]) -> bool:
    try:
        access_token = _get_wecom_access_token()
        r = requests.post(
            f"{WECOM_PROXY_URL}/cgi-bin/message/send",
            params={"access_token": access_token},
            json=body,
            timeout=15,
        )
        r.raise_for_status()
        data = r.json()
        if data.get("errcode", 0) != 0:
            if data.get("errcode") in (40014, 42001):
                _TOKEN_CACHE.clear()
            logger.error("发送企业微信消息失败: %s", data)
            return False
        return True
    except Exception as exc:
        logger.error("发送企业微信消息异常: %s", exc)
        return False


def send_wecom_text(text: str, touser: Optional[str] = None) -> bool:
    return _post_wecom_message(
        {
            "touser": touser or WECOM_TOUSER,
            "msgtype": "text",
            "agentid": WECOM_AGENTID,
            "text": {"content": _truncate_utf8(text)},
        }
    )


def send_wecom_card(card: CardReply, touser: Optional[str] = None) -> bool:
    desc = card.to_card_description()
    if desc is None:
        return send_wecom_text(card.to_plain_text(), touser=touser)
    url = card.url or _default_card_url()
    btntxt = card.btntxt if KOMARI_PUBLIC_URL else "详情"
    ok = _post_wecom_message(
        {
            "touser": touser or WECOM_TOUSER,
            "msgtype": "textcard",
            "agentid": WECOM_AGENTID,
            "textcard": {
                "title": card.title.encode("utf-8")[:128].decode("utf-8", errors="ignore"),
                "description": desc,
                "url": url,
                "btntxt": btntxt,
            },
        }
    )
    if not ok:
        return send_wecom_text(card.to_plain_text(), touser=touser)
    return True


def send_wecom_reply(payload: ReplyPayload, touser: Optional[str] = None) -> None:
    if isinstance(payload, CardReply):
        send_wecom_card(payload, touser=touser)
    else:
        send_wecom_text(str(payload or ""), touser=touser)


def build_menu_payload() -> Dict[str, Any]:
    return {
        "button": [
            {"type": "click", "name": "节点总览", "key": "总览"},
            {
                "name": "监控工具",
                "sub_button": [
                    {"type": "click", "name": "服务监控", "key": "服务"},
                    {"type": "click", "name": "代理节点", "key": "代理"},
                    {"type": "click", "name": "离线与异常", "key": "离线"},
                    {"type": "click", "name": "高负载排行", "key": "排行"},
                    {"type": "click", "name": "延迟监测", "key": "延迟"},
                ],
            },
            {"type": "click", "name": "快捷帮助", "key": "帮助"},
        ]
    }


def sync_wecom_menu() -> Tuple[bool, str]:
    if not (WECOM_CORPID and WECOM_CORPSECRET and WECOM_AGENTID):
        return False, "企业微信参数未配置完整"
    try:
        access_token = _get_wecom_access_token()
        r = requests.post(
            f"{WECOM_PROXY_URL}/cgi-bin/menu/create",
            params={"access_token": access_token, "agentid": WECOM_AGENTID},
            json=build_menu_payload(),
            timeout=15,
        )
        r.raise_for_status()
        data = r.json()
        if data.get("errcode", 0) != 0:
            return False, f"企微接口拒绝：{data}"
        return True, "底部快捷菜单已同步（重新进入聊天窗口即可看到）"
    except Exception as exc:
        return False, f"同步底部菜单失败：{exc}"


def _is_user_allowed(userid: str) -> bool:
    uid = str(userid or "").strip()
    if not uid:
        return False
    if WECOM_ALLOWED_USERS:
        allowed = {x.strip() for x in re.split(r"[|,\s;，]+", WECOM_ALLOWED_USERS) if x.strip()}
        return "*" in allowed or "@all" in allowed or uid in allowed
    if WECOM_TOUSER and WECOM_TOUSER != "@all":
        allowed = {x.strip() for x in re.split(r"[|,\s;，]+", WECOM_TOUSER) if x.strip()}
        return uid in allowed
    return True


def _mark_msg_seen(msg_id: str) -> bool:
    if not msg_id:
        return False
    with _LOCK:
        if msg_id in _SEEN_MSGS:
            return True
        _SEEN_MSGS[msg_id] = time.time()
        while len(_SEEN_MSGS) > 256:
            _SEEN_MSGS.popitem(last=False)
        return False


# =============================================================================
# Interactive Commands
# =============================================================================


def _find_node(entries: List[Dict[str, Any]], token: str) -> Optional[Dict[str, Any]]:
    raw = str(token or "").strip()
    if not raw:
        return None
    m = re.fullmatch(r"#?(\d+)", raw)
    if m:
        seq = int(m.group(1))
        for item in entries:
            if item["seq"] == seq:
                return item
        return None
    low = raw.lower()
    for item in entries:
        name = str((item.get("node") or {}).get("name") or "").lower()
        if name == low:
            return item
    for item in entries:
        name = str((item.get("node") or {}).get("name") or "").lower()
        if low in name:
            return item
    return None


def _cmd_help() -> CardReply:
    return CardReply(
        title="🖥️ Komari 监控交互助手",
        gray="点击底部快捷菜单，或直接发中文指令",
        lines=(
            "总览 / 1 · 服务器在线状态与实时详情",
            "服务 [分组/关键词] · 服务监控插件总览与筛选",
            "代理 / 巡检 · 查看代理节点 / 立即触发巡检",
            "离线 / 排行 · 故障异常筛选与高负载排行",
            "延迟 [编号] / 流量 [编号] · Ping 与流量统计",
            "静音 1 / 恢复 1 · 开关节点离线告警",
            "日志 / 菜单 · 查看告警日志 / 同步底栏",
        ),
        highlight="示例：发「服务」查服务监控 · 发「代理」查代理节点 · 发「1」查节点详情",
    )


_SW_KIND_TAG = {
    "http": "HTTP",
    "https": "HTTPS",
    "tcp": "TCP",
    "hysteria2": "HY2",
    "docker": "DOCKER",
    "systemd": "SYSD",
    "tls": "TLS",
    "subscription": "SUB",
}


def _sw_state_icon(state: str) -> str:
    return {
        "up": "🟢",
        "down": "🔴",
        "warn": "🟡",
        "recovering": "🟠",
        "paused": "⏸️",
    }.get(str(state or "").lower(), "⚪")


def _sw_fmt_item(x: Dict[str, Any]) -> str:
    icon = _sw_state_icon(str(x.get("state") or ""))
    kind = _SW_KIND_TAG.get(str(x.get("kind") or "").lower(), str(x.get("kind") or "SVC").upper())
    name = str(x.get("name") or "未命名")[:18]
    ms = x.get("ms")
    rate = x.get("rate")
    parts = [f"{icon} [{kind}] {name}"]
    if ms is not None:
        parts.append(f"{int(round(float(ms)))}ms")
    if rate is not None:
        r = float(rate)
        parts.append(f"{r:.1f}%" if r >= 99.95 else f"{r:.2f}%")
    if x.get("badge"):
        parts.append(str(x["badge"])[:10])
    return " · ".join(parts)


def _cmd_services(filter_mode: str = "all", query: str = "") -> CardReply:
    ok, data, err = komari.get_service_watch_home()
    if not ok:
        return CardReply(
            title="🔌 无法读取服务监控插件",
            gray="插件：service-watch",
            lines=(err,),
            highlight="请确认 Komari 已启用 service-watch 且 bot 已配置管理员凭证",
        )
    all_items = [x for x in (data.get("items") or []) if isinstance(x, dict)]
    if not all_items:
        return CardReply(
            title="🩺 服务监控（0 项）",
            gray="service-watch 暂无已配置监控项",
            highlight="请在 Komari 后台「服务监控」插件中添加监控项",
        )

    q = str(query or "").strip()
    ql = q.lower()
    mode = filter_mode
    if ql in {"异常", "故障", "关注", "需关注", "down", "issue", "warn"}:
        mode = "issue"
        q = ""
        ql = ""
    elif ql in {"代理", "代理节点", "proxy"}:
        mode = "proxy"
        q = ""
        ql = ""
    elif ql in {"普通", "普通服务", "svc"}:
        mode = "svc"
        q = ""
        ql = ""

    ok_cnt = sum(1 for x in all_items if x.get("state") == "up")
    down_cnt = sum(1 for x in all_items if x.get("state") == "down")
    warn_cnt = sum(1 for x in all_items if x.get("state") in ("warn", "recovering"))
    rate = data.get("rate")
    avg_ms = data.get("avgMs")
    meta_parts = [f"正常 {ok_cnt}/{len(all_items)}"]
    if down_cnt:
        meta_parts.append(f"异常 {down_cnt}")
    if warn_cnt:
        meta_parts.append(f"预警 {warn_cnt}")
    if rate is not None:
        meta_parts.append(f"24h {float(rate):.2f}%")
    if avg_ms is not None:
        meta_parts.append(f"均耗 {int(round(float(avg_ms)))}ms")

    if mode == "proxy":
        items = [x for x in all_items if x.get("proxy")]
        title_prefix = "🌐 代理节点监控"
    elif mode == "svc":
        items = [x for x in all_items if not x.get("proxy")]
        title_prefix = "🩺 普通服务监控"
    elif mode == "issue":
        items = [x for x in all_items if x.get("state") not in ("up", "paused")]
        title_prefix = "🚨 服务监控异常项"
    else:
        items = list(all_items)
        title_prefix = "🩺 服务监控总览"

    if ql:
        items = [
            x for x in items
            if ql in f"{x.get('name', '')} {x.get('group', '')} {x.get('kind', '')}".lower()
        ]
        title_prefix = f"🔍 服务筛选：{q[:16]}"

    if not items:
        if mode == "issue":
            return CardReply(
                title="✅ 服务监控全部正常",
                gray=" · ".join(meta_parts),
                lines=(f"共 {len(all_items)} 项服务与代理节点均运行正常。",),
                highlight="回复「服务」看分组汇总 · 「代理」看代理节点 · 「巡检」立即刷新",
            )
        return CardReply(
            title=f"{title_prefix}（0 项）",
            gray=" · ".join(meta_parts),
            lines=("未匹配到对应服务监控项，请更换分组名或关键词。",),
            highlight="回复「服务」查看全部分组名称",
        )

    # For unfiltered overview with many items, show issues first + compact per-group summary so it fits neatly in a card
    if mode == "all" and not ql and len(items) > 8:
        lines: List[str] = []
        bad_items = [x for x in items if x.get("state") in ("down", "warn", "recovering")]
        for x in bad_items[:4]:
            lines.append(_sw_fmt_item(x))
        groups: Dict[str, List[Dict[str, Any]]] = {}
        group_order: List[str] = []
        for x in items:
            gname = str(x.get("group") or ("代理节点" if x.get("proxy") else "未分组"))
            gkey = f"{'P:' if x.get('proxy') else 'S:'}{gname}"
            if gkey not in groups:
                groups[gkey] = []
                group_order.append(gkey)
            groups[gkey].append(x)
        for gkey in group_order[:8]:
            glist = groups[gkey]
            is_p = gkey.startswith("P:")
            gname = gkey[2:]
            g_up = sum(1 for x in glist if x.get("state") == "up")
            g_down = sum(1 for x in glist if x.get("state") == "down")
            g_ms = [float(x["ms"]) for x in glist if x.get("ms") is not None]
            avg_txt = f" · {int(round(sum(g_ms) / len(g_ms)))}ms" if g_ms else ""
            dot = "🔴" if g_down else ("🟢" if g_up == len(glist) else "🟡")
            tag = "代理" if is_p else "服务"
            lines.append(f"{dot} {gname}（{tag}）：{g_up}/{len(glist)} 正常{avg_txt}")
        return CardReply(
            title=f"{title_prefix}（{ok_cnt}/{len(all_items)} 正常）",
            gray=" · ".join(meta_parts),
            lines=tuple(lines),
            highlight="回复「服务 分组名/关键词」看明细 · 「代理」 · 「服务 异常」 · 「巡检」",
        )

    lines = [_sw_fmt_item(x) for x in items[:10]]
    if len(items) > 10:
        lines.append(f"… 共 {len(items)} 项，发「服务 关键词」可精准筛选")
    return CardReply(
        title=f"{title_prefix}（{len(items)} 项）",
        gray=" · ".join(meta_parts),
        lines=tuple(lines),
        highlight="回复「服务」看分组总览 · 「巡检」立即刷新 · 「总览」看服务器",
    )


def _cmd_service_check() -> CardReply:
    ok, msg = komari.trigger_service_watch_check()
    if not ok:
        return CardReply(title="❌ 触发巡检失败", gray="service-watch", lines=(msg,))
    return CardReply(
        title="✅ 已触发服务监控巡检",
        gray="service-watch 正在执行全量探测",
        lines=(msg, "稍等几秒回复「服务」查看最新状态与耗时。"),
        highlight="回复「服务」查看结果 · 「服务 异常」仅看故障项",
    )


def _cmd_overview() -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", gray="无法连接 Komari", lines=(err,))
    if not entries:
        return CardReply(title="🖥️ 暂无监控节点", gray="Komari 尚未接入任何服务器")

    online_cnt = sum(1 for e in entries if e["online"])
    offline_cnt = len(entries) - online_cnt
    lines: List[str] = []
    for e in entries[:8]:
        dot = "🟢" if e["online"] else "🔴"
        label = _node_display_name(e)[:20]
        if e["online"]:
            lines.append(f"[{e['seq']}] {dot} {label} · CPU {e['cpu_pct']:.0f}% 内存 {e['ram_pct']:.0f}%")
        else:
            lines.append(f"[{e['seq']}] {dot} {label} · 已离线")
    if len(entries) > 8:
        lines.append(f"… 共 {len(entries)} 台，直接发节点名可查更多")

    # Best-effort append service-watch plugin summary line
    sw_ok, sw_data, _ = komari.get_service_watch_home()
    if sw_ok and isinstance(sw_data.get("items"), list) and sw_data["items"]:
        sw_items = sw_data["items"]
        sw_up = sum(1 for x in sw_items if x.get("state") == "up")
        sw_down = sum(1 for x in sw_items if x.get("state") == "down")
        sw_icon = "🔴" if sw_down else "🩺"
        rate_txt = f" · 24h {float(sw_data['rate']):.1f}%" if sw_data.get("rate") is not None else ""
        lines.append(f"{sw_icon} 服务监控：{sw_up}/{len(sw_items)} 正常{rate_txt}")

    return CardReply(
        title=f"🖥️ 节点总览（在线 {online_cnt} / 共 {len(entries)}）",
        gray=f"在线 {online_cnt} 台 · 离线 {offline_cnt} 台",
        lines=tuple(lines),
        highlight="回复编号查节点 · 「服务」看服务监控 · 「代理」 · 「离线」",
    )


def _cmd_offline() -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    off = [e for e in entries if not e["online"]]
    sw_bad: List[Dict[str, Any]] = []
    sw_ok, sw_data, _ = komari.get_service_watch_home()
    if sw_ok and isinstance(sw_data.get("items"), list):
        sw_bad = [x for x in sw_data["items"] if x.get("state") in ("down", "warn", "recovering")]

    if not off and not sw_bad:
        sw_note = f" · 服务监控 {len(sw_data.get('items') or [])} 项正常" if sw_ok else ""
        return CardReply(
            title="✅ 全部节点与服务正常",
            gray=f"共监测 {len(entries)} 台服务器{sw_note}",
            highlight="回复「总览」或「服务」查看详细指标",
        )
    lines = [f"[{e['seq']}] 🔴 节点离线 · {_node_display_name(e)[:22]}" for e in off[:6]]
    for x in sw_bad[:6]:
        lines.append(_sw_fmt_item(x))
    return CardReply(
        title=f"⚠️ 异常汇总（节点 {len(off)} · 服务 {len(sw_bad)}）",
        gray="离线服务器与服务监控异常项",
        lines=tuple(lines[:10]),
        highlight="回复「静音 编号」关节点告警 · 「服务 异常」看服务明细",
    )


def _cmd_rank() -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    online = [e for e in entries if e["online"]]
    if not online:
        return CardReply(title="📊 暂无在线节点", gray="当前没有活跃上报的服务器")
    online.sort(key=lambda e: max(e["cpu_pct"], e["ram_pct"]), reverse=True)
    lines: List[str] = []
    for e in online[:8]:
        rec = e["recent"] or {}
        load1 = float((rec.get("load") or {}).get("load1") or 0.0)
        lines.append(
            f"[{e['seq']}] {_node_display_name(e)[:18]} · CPU {e['cpu_pct']:.1f}% · 内存 {e['ram_pct']:.0f}% · 负载 {load1:.2f}"
        )
    return CardReply(
        title="📊 高负载节点排行",
        gray="按 CPU / 内存占用峰值降序",
        lines=tuple(lines),
        highlight="回复编号（如 1）查看完整实时遥测",
    )


def _cmd_node_detail(token: str) -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    item = _find_node(entries, token)
    if not item:
        return CardReply(
            title=f"❓ 未找到节点「{token}」",
            gray="请先回复「总览」查看节点编号",
            highlight="支持编号（如 1）或节点名称关键词",
        )
    node = item["node"]
    rec = item["recent"] or {}
    name = _node_display_name(item)
    url = _default_card_url(item["uuid"])
    if not item["online"]:
        os_str = str(node.get("os") or "未知系统")[:32]
        cores = node.get("cpu_cores") or "-"
        return CardReply(
            title=f"🔴 {name} [#{item['seq']}] · 已离线",
            gray=f"{os_str} · {cores} 核",
            lines=(
                f"内存总量：{_fmt_bytes(item['ram_total'])}",
                f"磁盘总量：{_fmt_bytes(item['disk_total'])}",
                "当前未收到实时心跳，请检查主机网络或 Agent 状态。",
            ),
            highlight=f"回复：静音 {item['seq']} 关闭离线告警 · 恢复 {item['seq']} 重新开启",
            url=url,
        )

    load = rec.get("load") or {}
    net = rec.get("network") or {}
    conn = rec.get("connections") or {}
    swap = rec.get("swap") or {}
    lines = [
        f"CPU：{item['cpu_pct']:.1f}%（{node.get('cpu_cores') or '-'}核 · 负载 {float(load.get('load1') or 0):.2f} / {float(load.get('load5') or 0):.2f}）",
        f"内存：{_fmt_bytes(item['ram_used'])} / {_fmt_bytes(item['ram_total'])}（{item['ram_pct']:.1f}%）",
        f"磁盘：{_fmt_bytes(item['disk_used'])} / {_fmt_bytes(item['disk_total'])}（{item['disk_pct']:.1f}%）",
        f"网速：↑ {_fmt_speed(net.get('up'))}  ↓ {_fmt_speed(net.get('down'))}",
        f"总流量：↑ {_fmt_bytes(net.get('totalUp'))}  ↓ {_fmt_bytes(net.get('totalDown'))}",
        f"连接 / 运行：TCP {int(conn.get('tcp') or 0)} · UDP {int(conn.get('udp') or 0)} · 在线 {_fmt_uptime(rec.get('uptime'))}",
    ]
    if int(swap.get("total") or 0) > 0 and int(swap.get("used") or 0) > 0:
        lines.append(f"Swap：{_fmt_bytes(swap.get('used'))} / {_fmt_bytes(swap.get('total'))}")
    return CardReply(
        title=f"🟢 {name} [#{item['seq']}]",
        gray=str(node.get("os") or "Linux")[:44],
        lines=tuple(lines),
        highlight=f"回复：延迟 {item['seq']} · 流量 {item['seq']} · 静音 {item['seq']}",
        url=url,
    )


def _cmd_ping(token: str = "") -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    if token:
        item = _find_node(entries, token)
        if not item:
            return CardReply(title=f"❓ 未找到节点「{token}」", gray="回复「总览」查看可用编号")
        ok_p, pdata, perr = komari.get_ping_records(item["uuid"], hours=1)
        if not ok_p:
            return CardReply(title="❌ 获取延迟失败", gray=_node_display_name(item), lines=(perr,))
        tasks_map = {
            int(t.get("id") or 0): str(t.get("name") or f"任务{t.get('id')}")
            for t in (pdata.get("tasks") or [])
            if isinstance(t, dict)
        }
        records = pdata.get("records") or []
        by_task: Dict[int, List[int]] = {}
        for r in records:
            if not isinstance(r, dict):
                continue
            tid = int(r.get("task_id") or 0)
            by_task.setdefault(tid, []).append(int(r.get("value") or -1))
        if not by_task:
            return CardReply(
                title=f"📡 延迟监测 · {_node_display_name(item)}",
                gray="最近 1 小时无 Ping 记录",
                url=_default_card_url(item["uuid"]),
            )
        lines: List[str] = []
        for tid, vals in list(by_task.items())[:8]:
            valid = [v for v in vals if v >= 0]
            loss = (len(vals) - len(valid)) * 100.0 / max(1, len(vals))
            avg = (sum(valid) / len(valid)) if valid else -1
            tname = tasks_map.get(tid, f"任务#{tid}")[:16]
            avg_txt = f"{avg:.1f}ms" if avg >= 0 else "超时"
            lines.append(f"• {tname}：{avg_txt}（丢包 {loss:.1f}%）")
        return CardReply(
            title=f"📡 延迟监测 · {_node_display_name(item)}",
            gray="最近 1 小时统计",
            lines=tuple(lines),
            url=_default_card_url(item["uuid"]),
        )

    ok_t, tasks, terr = komari.list_ping_tasks()
    if not ok_t:
        return CardReply(title="❌ 获取延迟任务失败", lines=(terr,))
    if not tasks:
        return CardReply(title="📡 暂无延迟监控任务", gray="可在 Komari 后台添加 Ping 监测")
    lines = [
        f"• {str(t.get('name') or '未命名')[:22]} ({str(t.get('type') or 'icmp').upper()} · {t.get('interval') or 60}s)"
        for t in tasks[:8]
    ]
    return CardReply(
        title=f"📡 延迟监控任务（{len(tasks)} 项）",
        gray="指定节点编号可查看 1 小时平均延迟与丢包",
        lines=tuple(lines),
        highlight="回复「延迟 1」查看第 1 台节点的实时延迟",
    )


def _cmd_traffic(token: str = "") -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    if token:
        item = _find_node(entries, token)
        if not item:
            return CardReply(title=f"❓ 未找到节点「{token}」", gray="回复「总览」查看编号")
        ok_t, tdata, _ = komari.get_client_traffic(item["uuid"])
        rec = item["recent"] or {}
        net = rec.get("network") or {}
        lines: List[str] = []
        if ok_t and tdata:
            up = tdata.get("up") or tdata.get("total_up") or net.get("totalUp") or 0
            down = tdata.get("down") or tdata.get("total_down") or net.get("totalDown") or 0
            limit = tdata.get("limit") or (item["node"] or {}).get("traffic_limit") or 0
            lines.append(f"周期上行：{_fmt_bytes(up)}")
            lines.append(f"周期下行：{_fmt_bytes(down)}")
            if limit:
                lines.append(f"流量限额：{_fmt_bytes(limit)}")
        else:
            lines.append(f"累计上行：{_fmt_bytes(net.get('totalUp'))}")
            lines.append(f"累计下行：{_fmt_bytes(net.get('totalDown'))}")
            limit = (item["node"] or {}).get("traffic_limit") or 0
            if limit:
                lines.append(f"流量限额：{_fmt_bytes(limit)}")
        return CardReply(
            title=f"📈 流量统计 · {_node_display_name(item)}",
            gray="实时与周期流量概览",
            lines=tuple(lines),
            url=_default_card_url(item["uuid"]),
        )

    lines = []
    for e in entries[:8]:
        net = (e["recent"] or {}).get("network") or {}
        lines.append(
            f"[{e['seq']}] {_node_display_name(e)[:16]} · ↑{_fmt_bytes(net.get('totalUp'))} ↓{_fmt_bytes(net.get('totalDown'))}"
        )
    return CardReply(
        title="📈 节点流量总览",
        gray="累计上报流量（上行 / 下行）",
        lines=tuple(lines),
        highlight="回复「流量 1」查看单节点流量配额详情",
    )


def _cmd_logs() -> CardReply:
    ok, rows, err = komari.get_logs(limit=6)
    if not ok:
        return CardReply(
            title="📜 无法读取告警日志",
            gray="该功能需要配置 KOMARI_API_KEY 或管理员账号密码",
            lines=(err,),
        )
    if not rows:
        return CardReply(title="📜 暂无最近日志", gray="Komari 日志记录为空")
    lines: List[str] = []
    for row in rows[:6]:
        if not isinstance(row, dict):
            continue
        mtype = str(row.get("msg_type") or row.get("type") or "info")
        msg = str(row.get("message") or row.get("msg") or "").strip().replace("\n", " ")[:48]
        t = str(row.get("time") or row.get("created_at") or "")[5:16].replace("T", " ")
        lines.append(f"• [{t}] ({mtype}) {msg}")
    return CardReply(
        title="📜 Komari 最近系统与告警日志",
        gray=f"展示最近 {len(lines)} 条记录",
        lines=tuple(lines),
    )


def _cmd_toggle_offline_alert(token: str, enable: bool) -> CardReply:
    ok, entries, err = komari.get_nodes_with_status()
    if not ok:
        return CardReply(title="❌ 获取节点失败", lines=(err,))
    item = _find_node(entries, token)
    if not item:
        return CardReply(title=f"❓ 未找到节点「{token}」", gray="回复「总览」查看节点编号")
    done, msg = komari.set_offline_notification(item["uuid"], enabled=enable)
    name = _node_display_name(item)
    if done:
        icon = "🔔" if enable else "🔕"
        return CardReply(
            title=f"{icon} {msg} · {name}",
            gray=f"节点 #{item['seq']} 离线通知状态已更新",
            url=_default_card_url(item["uuid"]),
        )
    return CardReply(
        title="❌ 操作失败",
        gray=name,
        lines=(msg,),
        highlight="请确认已配置 KOMARI_API_KEY 或管理员账号密码",
    )


def handle_text_command(raw_text: str) -> ReplyPayload:
    text = str(raw_text or "").strip()
    if not text:
        return _cmd_help()
    text = re.sub(r"^/(?:km|komari)\b\s*", "", text, flags=re.IGNORECASE).strip()
    if not text:
        return _cmd_overview()

    low = text.lower()
    if low in {"帮助", "help", "?", "？", "/help"}:
        return _cmd_help()
    if low in {"总览", "列表", "节点", "状态", "list", "status", "nodes", "all"}:
        return _cmd_overview()
    if low in {"离线", "异常", "掉线", "offline", "down"}:
        return _cmd_offline()
    if low in {"排行", "负载", "top", "rank", "load"}:
        return _cmd_rank()
    if low in {"日志", "告警", "logs", "log"}:
        return _cmd_logs()
    if low in {"菜单", "同步菜单", "menu"}:
        ok, msg = sync_wecom_menu()
        return CardReply(title="✅ 底部菜单已同步" if ok else "❌ 同步菜单失败", gray="企微自定义菜单", lines=(msg,))
    if low in {"测试", "test"}:
        ok, msg = komari.trigger_test_notification()
        return CardReply(title="✅ 测试通知已触发" if ok else "❌ 触发失败", lines=(msg,))
    if low in {"巡检", "服务巡检", "刷新服务", "check"}:
        return _cmd_service_check()
    if low in {"代理", "代理节点", "proxy", "hy2"}:
        return _cmd_services(filter_mode="proxy")

    m_svc = re.match(r"^(?:服务监控|服务|插件|监控|svc|services)\s*(.*)$", text, re.IGNORECASE)
    if m_svc:
        q = m_svc.group(1).strip()
        if q.lower() in {"巡检", "刷新", "check", "refresh"}:
            return _cmd_service_check()
        return _cmd_services(filter_mode="all", query=q)

    m_ping = re.match(r"^(?:延迟|ping)\s*(.*)$", text, re.IGNORECASE)
    if m_ping:
        return _cmd_ping(m_ping.group(1).strip())

    m_traffic = re.match(r"^(?:流量|traffic)\s*(.*)$", text, re.IGNORECASE)
    if m_traffic:
        return _cmd_traffic(m_traffic.group(1).strip())

    m_mute = re.match(r"^(?:静音|关闭告警|mute|silence)\s+(.+)$", text, re.IGNORECASE)
    if m_mute:
        return _cmd_toggle_offline_alert(m_mute.group(1).strip(), enable=False)

    m_unmute = re.match(r"^(?:恢复|开启告警|unmute)\s+(.+)$", text, re.IGNORECASE)
    if m_unmute:
        return _cmd_toggle_offline_alert(m_unmute.group(1).strip(), enable=True)

    m_view = re.match(r"^(?:看|详情|查看|节点|info)\s+(.+)$", text, re.IGNORECASE)
    if m_view:
        return _cmd_node_detail(m_view.group(1).strip())

    # Direct number or node name keyword -> lookup node detail
    return _cmd_node_detail(text)


# =============================================================================
# HTTP Routes: Health, WeCom Callback, Komari Webhook Receiver, Menu Sync
# =============================================================================


@app.get("/healthz")
def healthz():
    return jsonify(
        ok=True,
        komari_base_url=KOMARI_BASE_URL,
        wecom_configured=bool(WECOM_CORPID and WECOM_CORPSECRET and WECOM_AGENTID),
        callback_configured=bool(WECOM_TOKEN and WECOM_ENCODING_AES_KEY),
    )


@app.post("/api/menu/sync")
def api_sync_menu():
    if WEBHOOK_SECRET:
        provided = request.headers.get("X-Webhook-Secret") or request.args.get("secret") or ""
        if provided != WEBHOOK_SECRET:
            return jsonify(ok=False, message="Forbidden"), 403
    ok, msg = sync_wecom_menu()
    return jsonify(ok=ok, message=msg), (200 if ok else 502)


@app.post("/api/komari/webhook")
def komari_webhook():
    """Receive Komari alert webhook (`text/plain` or `application/json`) and push WeCom card."""
    if WEBHOOK_SECRET:
        provided = request.headers.get("X-Webhook-Secret") or request.args.get("secret") or ""
        if provided != WEBHOOK_SECRET:
            return jsonify(ok=False, message="Forbidden"), 403

    raw_body = request.get_data(as_text=True) or ""
    title = "⚠️ Komari 监控告警"
    lines: List[str] = []
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        if isinstance(payload, dict):
            ev = str(payload.get("event") or payload.get("title") or "").strip()
            emoji = str(payload.get("emoji") or "⚠️").strip()
            if ev:
                title = f"{emoji} {ev}"
            msg = str(payload.get("message") or payload.get("body") or payload.get("content") or "").strip()
            if msg:
                lines.extend(ln.strip() for ln in msg.splitlines() if ln.strip())
    if not lines and raw_body.strip():
        raw_lines = [ln.strip() for ln in raw_body.strip().splitlines() if ln.strip()]
        if raw_lines:
            title = raw_lines[0][:60]
            lines = raw_lines[1:7]

    # Try matching mentioned server name to attach quick-reply node number
    matched_hint = "回复「总览」查看全部节点 · 「离线」查异常"
    matched_url = _default_card_url()
    ok, entries, _ = komari.get_nodes_with_status()
    if ok and entries:
        hay = (title + " " + " ".join(lines)).lower()
        for e in entries:
            n = str((e.get("node") or {}).get("name") or "").strip()
            if n and n.lower() in hay:
                matched_hint = f"回复 {e['seq']} 查实时详情 · 静音 {e['seq']} 关闭该节点离线告警"
                matched_url = _default_card_url(e["uuid"])
                break

    card = CardReply(
        title=title,
        gray=time.strftime("%Y-%m-%d %H:%M:%S"),
        lines=tuple(lines[:6]) or ("收到来自 Komari 的监控通知。",),
        highlight=matched_hint,
        url=matched_url,
    )
    ok_send = send_wecom_card(card)
    return jsonify(ok=ok_send), (200 if ok_send else 502)


@app.route("/api/wecom/callback", methods=["GET", "POST"])
def wecom_callback():
    if not (WECOM_TOKEN and WECOM_ENCODING_AES_KEY and WECOM_CORPID):
        return Response("WeCom callback not configured", status=503, mimetype="text/plain")

    msg_signature = request.args.get("msg_signature", "")
    timestamp = request.args.get("timestamp", "")
    nonce = request.args.get("nonce", "")

    if request.method == "GET":
        echostr = request.args.get("echostr", "")
        try:
            plain = wecom_crypto.verify_url(
                WECOM_TOKEN, WECOM_ENCODING_AES_KEY, WECOM_CORPID, msg_signature, timestamp, nonce, echostr
            )
            return Response(plain, status=200, mimetype="text/plain")
        except Exception as exc:
            logger.warning("企微 URL 校验失败: %s", exc)
            return Response("invalid signature", status=403, mimetype="text/plain")

    try:
        msg = wecom_crypto.decrypt_message(
            WECOM_TOKEN, WECOM_ENCODING_AES_KEY, WECOM_CORPID, msg_signature, timestamp, nonce, request.get_data()
        )
    except Exception as exc:
        logger.warning("企微消息解密失败: %s", exc)
        return Response("invalid payload", status=403, mimetype="text/plain")

    msg_type = (msg.get("MsgType") or "").lower()
    from_user = (msg.get("FromUserName") or "").strip()
    msg_id = (msg.get("MsgId") or "").strip()
    if msg_id and _mark_msg_seen(msg_id):
        return Response("success", status=200, mimetype="text/plain")

    if msg_type == "event":
        event_name = (msg.get("Event") or "").lower()
        event_key = (msg.get("EventKey") or "").strip()
        if event_name == "click" and event_key:
            content = event_key
        else:
            return Response("success", status=200, mimetype="text/plain")
    elif msg_type == "text":
        content = (msg.get("Content") or "").strip()
    else:
        return Response("success", status=200, mimetype="text/plain")

    if not content:
        return Response("success", status=200, mimetype="text/plain")

    if not _is_user_allowed(from_user):
        logger.warning("拒绝未授权企微用户 %s 的指令", from_user)
        return Response("success", status=200, mimetype="text/plain")

    def _worker():
        try:
            reply = handle_text_command(content)
            send_wecom_reply(reply, touser=from_user)
        except Exception as exc:
            logger.exception("处理指令异常: %s", exc)
            send_wecom_text(f"❌ 执行异常：{exc}", touser=from_user)

    threading.Thread(target=_worker, daemon=True, name="komari-bot-cmd").start()
    return Response("success", status=200, mimetype="text/plain")


def _startup_sync_menu():
    if WECOM_CORPID and WECOM_CORPSECRET and WECOM_AGENTID:
        ok, msg = sync_wecom_menu()
        logger.info("启动同步企微底部菜单: ok=%s msg=%s", ok, msg)


if os.getenv("WECOM_AUTO_SYNC_MENU", "1").strip() not in ("0", "false", "False"):
    threading.Thread(target=_startup_sync_menu, daemon=True, name="komari-bot-menu").start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8092")))
