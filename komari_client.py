"""HTTP client for Komari monitor (komari-monitor/komari).

Supports both public read endpoints (`/api/nodes`, `/api/recent/:uuid`,
`/api/task/ping`, `/api/records/ping`) and authenticated admin endpoints
(`/api/admin/logs`, `/api/admin/notification/offline*`, `/api/admin/client/:uuid/traffic`)
via API Key (`Authorization: Bearer ...`) or session cookie login (`/api/login`).
"""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

logger = logging.getLogger("komari_wecom_bot.client")


def _parse_iso_ts(raw: Any) -> float:
    s = str(raw or "").strip()
    if not s:
        return 0.0
    try:
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return 0.0


class KomariClient:
    def __init__(
        self,
        base_url: str,
        api_key: str = "",
        username: str = "",
        password: str = "",
        timeout: int = 12,
        online_ttl: int = 75,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key.strip()
        self.username = username.strip()
        self.password = password
        self.timeout = timeout
        self.online_ttl = max(30, online_ttl)
        self._lock = threading.RLock()
        self._session = requests.Session()
        self._logged_in_at = 0.0
        if self.api_key:
            self._session.headers["Authorization"] = f"Bearer {self.api_key}"

    def _has_admin_creds(self) -> bool:
        return bool(self.api_key or (self.username and self.password))

    def _ensure_login(self, force: bool = False) -> bool:
        if self.api_key:
            return True
        if not (self.username and self.password):
            return False
        with self._lock:
            now = time.time()
            if not force and self._logged_in_at and (now - self._logged_in_at) < 3600:
                return True
            try:
                r = self._session.post(
                    f"{self.base_url}/api/login",
                    json={"username": self.username, "password": self.password},
                    timeout=self.timeout,
                )
                if r.status_code == 200:
                    data = r.json() if r.content else {}
                    if data.get("status") != "error":
                        self._logged_in_at = now
                        return True
                logger.warning("Komari 登录失败: HTTP %s %s", r.status_code, r.text[:160])
            except Exception as exc:
                logger.warning("Komari 登录异常: %s", exc)
            return False

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Dict[str, Any]] = None,
        json_body: Any = None,
        require_auth: bool = False,
    ) -> Tuple[bool, Any, str]:
        if require_auth and not self._ensure_login():
            return False, None, "未配置 Komari 管理员凭证（KOMARI_API_KEY 或账号密码）"
        url = f"{self.base_url}{path}"
        for attempt in range(2):
            try:
                r = self._session.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    timeout=self.timeout,
                )
                if r.status_code in (401, 403) and attempt == 0 and self.username and self.password and not self.api_key:
                    if self._ensure_login(force=True):
                        continue
                if r.status_code >= 400:
                    msg = ""
                    try:
                        msg = str(r.json().get("message") or "")
                    except Exception:
                        msg = r.text[:120]
                    return False, None, msg or f"HTTP {r.status_code}"
                payload = r.json() if r.content else {}
                if isinstance(payload, dict) and payload.get("status") == "error":
                    return False, None, str(payload.get("message") or "接口返回错误")
                data = payload.get("data", payload) if isinstance(payload, dict) else payload
                return True, data, ""
            except Exception as exc:
                if attempt == 0:
                    continue
                return False, None, str(exc)
        return False, None, "请求失败"

    def list_nodes(self) -> Tuple[bool, List[Dict[str, Any]], str]:
        # Try /api/nodes first; if private site requires auth, log in and retry
        ok, data, err = self._request("GET", "/api/nodes", require_auth=False)
        if not ok and self._has_admin_creds():
            ok, data, err = self._request("GET", "/api/nodes", require_auth=True)
        if not ok:
            return False, [], err
        if isinstance(data, list):
            nodes = [n for n in data if isinstance(n, dict)]
        else:
            nodes = []
        nodes.sort(key=lambda n: (int(n.get("weight") or 0), str(n.get("name") or "").lower()))
        return True, nodes, ""

    def get_recent(self, uuid: str) -> Optional[Dict[str, Any]]:
        if not uuid:
            return None
        ok, data, _ = self._request("GET", f"/api/recent/{uuid}", require_auth=False)
        if not ok and self._has_admin_creds():
            ok, data, _ = self._request("GET", f"/api/recent/{uuid}", require_auth=True)
        if not ok or not isinstance(data, list) or not data:
            return None
        latest = data[-1]
        return latest if isinstance(latest, dict) else None

    def get_nodes_with_status(self) -> Tuple[bool, List[Dict[str, Any]], str]:
        ok, nodes, err = self.list_nodes()
        if not ok:
            return False, [], err
        if not nodes:
            return True, [], ""

        now = time.time()
        recent_map: Dict[str, Optional[Dict[str, Any]]] = {}
        with ThreadPoolExecutor(max_workers=min(8, max(1, len(nodes)))) as pool:
            futs = {pool.submit(self.get_recent, str(n.get("uuid") or "")): str(n.get("uuid") or "") for n in nodes}
            for fut in as_completed(futs):
                u = futs[fut]
                try:
                    recent_map[u] = fut.result()
                except Exception:
                    recent_map[u] = None

        enriched: List[Dict[str, Any]] = []
        for idx, node in enumerate(nodes, start=1):
            uuid = str(node.get("uuid") or "")
            rec = recent_map.get(uuid)
            updated_ts = _parse_iso_ts(rec.get("updated_at")) if rec else 0.0
            online = bool(rec and (updated_ts == 0.0 or (now - updated_ts) <= self.online_ttl))
            cpu_pct = float(((rec or {}).get("cpu") or {}).get("usage") or 0.0) if online else 0.0
            ram = (rec or {}).get("ram") or {}
            ram_total = int(ram.get("total") or node.get("mem_total") or 0)
            ram_used = int(ram.get("used") or 0) if online else 0
            ram_pct = (ram_used * 100.0 / ram_total) if (online and ram_total > 0) else 0.0
            disk = (rec or {}).get("disk") or {}
            disk_total = int(disk.get("total") or node.get("disk_total") or 0)
            disk_used = int(disk.get("used") or 0) if online else 0
            disk_pct = (disk_used * 100.0 / disk_total) if (online and disk_total > 0) else 0.0
            enriched.append(
                {
                    "seq": idx,
                    "uuid": uuid,
                    "node": node,
                    "recent": rec if online else None,
                    "online": online,
                    "cpu_pct": cpu_pct,
                    "ram_pct": ram_pct,
                    "ram_used": ram_used,
                    "ram_total": ram_total,
                    "disk_pct": disk_pct,
                    "disk_used": disk_used,
                    "disk_total": disk_total,
                }
            )
        return True, enriched, ""

    def list_ping_tasks(self) -> Tuple[bool, List[Dict[str, Any]], str]:
        ok, data, err = self._request("GET", "/api/task/ping", require_auth=False)
        if not ok and self._has_admin_creds():
            ok, data, err = self._request("GET", "/api/task/ping", require_auth=True)
        if not ok:
            return False, [], err
        return True, data if isinstance(data, list) else [], ""

    def get_ping_records(self, uuid: str, hours: int = 1) -> Tuple[bool, Dict[str, Any], str]:
        ok, data, err = self._request(
            "GET",
            "/api/records/ping",
            params={"uuid": uuid, "hours": str(hours)},
            require_auth=False,
        )
        if not ok and self._has_admin_creds():
            ok, data, err = self._request(
                "GET",
                "/api/records/ping",
                params={"uuid": uuid, "hours": str(hours)},
                require_auth=True,
            )
        if not ok:
            return False, {}, err
        return True, data if isinstance(data, dict) else {}, ""

    def get_client_traffic(self, uuid: str) -> Tuple[bool, Dict[str, Any], str]:
        ok, data, err = self._request("GET", f"/api/admin/client/{uuid}/traffic", require_auth=True)
        return ok, data if isinstance(data, dict) else {}, err

    def get_logs(self, limit: int = 8) -> Tuple[bool, List[Dict[str, Any]], str]:
        ok, data, err = self._request(
            "GET",
            "/api/admin/logs",
            params={"limit": str(limit), "page": "1"},
            require_auth=True,
        )
        if not ok:
            return False, [], err
        if isinstance(data, dict):
            rows = data.get("logs") or data.get("items") or data.get("records") or []
            return True, rows if isinstance(rows, list) else [], ""
        return True, data if isinstance(data, list) else [], ""

    def set_offline_notification(self, uuid: str, enabled: bool) -> Tuple[bool, str]:
        path = "/api/admin/notification/offline/enable" if enabled else "/api/admin/notification/offline/disable"
        ok, _, err = self._request("POST", path, json_body={"uuids": [uuid]}, require_auth=True)
        if not ok:
            return False, err or "操作失败"
        return True, "已开启离线告警" if enabled else "已静音离线告警"

    def trigger_test_notification(self) -> Tuple[bool, str]:
        ok, _, err = self._request("POST", "/api/admin/test/sendMessage", require_auth=True)
        if not ok:
            return False, err or "测试通知发送失败"
        return True, "已触发 Komari 测试通知"

    def rpc_call(
        self,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        *,
        require_auth: bool = True,
    ) -> Tuple[bool, Any, str]:
        """Call Komari JSON-RPC 2.0 endpoint (`/api/rpc2`), including installed plugins."""
        if require_auth and self._has_admin_creds():
            self._ensure_login()
        url = f"{self.base_url}/api/rpc2"
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
        for attempt in range(2):
            try:
                r = self._session.post(url, json=body, timeout=self.timeout)
                if r.status_code in (401, 403) and attempt == 0 and self.username and self.password and not self.api_key:
                    if self._ensure_login(force=True):
                        continue
                if r.status_code >= 400:
                    return False, None, f"HTTP {r.status_code}"
                payload = r.json() if r.content else {}
                if isinstance(payload, dict) and payload.get("error"):
                    err_obj = payload["error"]
                    code = err_obj.get("code") if isinstance(err_obj, dict) else None
                    msg = str(err_obj.get("message") or err_obj) if isinstance(err_obj, dict) else str(err_obj)
                    if code == -32041:
                        if attempt == 0 and self.username and self.password and not self.api_key and self._ensure_login(force=True):
                            continue
                        if not self._has_admin_creds():
                            return False, None, "插件接口需要管理员权限，请在 bot 环境变量配置 KOMARI_USERNAME / KOMARI_PASSWORD（或具备插件权限的 KOMARI_API_KEY）"
                        return False, None, "权限不足（Permission denied），请改用管理员账号密码（KOMARI_USERNAME / KOMARI_PASSWORD）或检查 API Key 权限"
                    if code == -32601:
                        return False, None, f"Komari 未安装或未启用对应插件方法（{method}）"
                    return False, None, msg
                return True, payload.get("result") if isinstance(payload, dict) else payload, ""
            except Exception as exc:
                if attempt == 0:
                    continue
                return False, None, str(exc)
        return False, None, "RPC 请求失败"

    def get_service_watch_home(self) -> Tuple[bool, Dict[str, Any], str]:
        """Fetch live summary & items from the Komari `service-watch` plugin."""
        ok, data, err = self.rpc_call("plugin:service-watch:home", {}, require_auth=True)
        if not ok:
            return False, {}, err
        if not isinstance(data, dict):
            return False, {}, "service-watch 返回格式异常"
        return True, data, ""

    def trigger_service_watch_check(self) -> Tuple[bool, str]:
        """Trigger an immediate check cycle in the `service-watch` plugin."""
        ok, _, err = self.rpc_call("plugin:service-watch:check", {"force": True}, require_auth=True)
        if not ok:
            return False, err or "触发巡检失败"
        return True, "已触发服务监控立即巡检"
