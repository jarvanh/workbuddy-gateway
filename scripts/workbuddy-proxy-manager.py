#!/usr/bin/env python3
"""复用现有 mihomo 节点池，为 WorkBuddy 账号维护独立出口。

配置来源是 workbuddy data/config.json 的 proxy 段：
- enabled：总开关；关闭时删除 wb-* listener 和 wb-eg-* 分组。
- subscriptionUrls：可配置多个订阅 URL，抓取失败使用各自缓存。
- listenerPorts：可选的本地 listener 端口；缺省从 7901 开始。
- preallocatePaths：扫码前没有凭据时仍预留的 workbuddy*.json 路径。

每轮读取现有 mihomo 配置，先移除上一轮 WorkBuddy overlay，再合入订阅节点，
按账号权益/授权到期排序，为每个账号选择健康且网段不重复的节点。节点不足时
把后面的账号写入 paused；一个节点都不可用时写 mode=serial，网关会串行发送
账号请求，并按 expiringFirst 优先处理快到期权益。

状态和配置都用临时文件 + rename；mihomo 热载使用 SAFE_PATHS 下的本地副本。
脚本不输出订阅 URL、代理认证字段或凭据内容。
"""
from __future__ import annotations

import argparse
import copy
import fcntl
import hashlib
import ipaddress
import json
import os
import shutil
import socket
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import yaml

DEFAULT_DATA_DIR = Path("/dropbox/self-hosted/workbuddy-gateway/data")
DEFAULT_PROXY_DIR = Path("/dropbox/self-hosted/zcode2api/proxy")
DEFAULT_CONFIG = DEFAULT_PROXY_DIR / "config.yaml"
DEFAULT_HOME_CONFIG = Path.home() / ".local/share/zcode2api-proxy/config.yaml"
DEFAULT_CONTROLLER = "http://127.0.0.1:9090"
DEFAULT_HEALTH_URL = "https://www.baidu.com"
DEFAULT_PORT_START = 7901
DEFAULT_PORT_COUNT = 32
SUB_CACHE_MAX_AGE = 24 * 3600
BAD_NODE_TTL = 6 * 3600
STATE_SCHEMA = 1


def log(msg: str) -> None:
    print(f"[{time.strftime('%F %T')}] {msg}", flush=True)


def atomic_write(path: Path, raw: bytes, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with open(tmp, "wb") as fh:
            fh.write(raw)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def read_json(path: Path, default: Any) -> Any:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def controller_json(ctrl: str, path: str, method: str = "GET", body: Any = None, timeout: float = 20) -> Any:
    raw = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        ctrl.rstrip("/") + path,
        data=raw,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = resp.read()
    return json.loads(payload) if payload.strip() else {}


def fetch_subscription(url: str) -> dict[str, Any]:
    req = urllib.request.Request(url, headers={"User-Agent": "workbuddy-proxy-manager/1"})
    with urllib.request.urlopen(req, timeout=35) as resp:
        raw = resp.read(32 * 1024 * 1024 + 1)
    if len(raw) > 32 * 1024 * 1024:
        raise ValueError("订阅响应超过32MiB")
    doc = yaml.safe_load(raw) or {}
    if not isinstance(doc, dict) or not isinstance(doc.get("proxies"), list):
        raise ValueError("订阅缺少 proxies 数组")
    return doc


def node_identity(node: dict[str, Any]) -> tuple[str, ...]:
    keys = ("type", "server", "port", "uuid", "username", "cipher", "password", "tls", "sni", "ws-opts", "grpc-opts", "reality-opts")
    return tuple(json.dumps(node.get(key), sort_keys=True, ensure_ascii=False) for key in keys)


def clean_name(raw: Any) -> str:
    text = str(raw or "node").strip().replace("/", "_")
    text = "".join(ch for ch in text if ch.isalnum() or ch in " ._:@-")
    return text.strip() or "node"


def merge_nodes(base: list[dict[str, Any]], subscription_docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    identities: set[tuple[str, ...]] = set()
    names: set[str] = set()
    for raw in base + [node for doc in subscription_docs for node in doc.get("proxies", [])]:
        if not isinstance(raw, dict) or not raw.get("name") or not raw.get("server"):
            continue
        node = copy.deepcopy(raw)
        identity = node_identity(node)
        if identity in identities:
            continue
        name = clean_name(node["name"])
        original = name
        suffix = 2
        while name in names:
            name = f"{original}-sub{suffix}"
            suffix += 1
        node["name"] = name[:180]
        identities.add(identity)
        names.add(node["name"])
        out.append(node)
    return out


def subscription_docs(proxy_dir: Path, urls: list[str]) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for idx, url in enumerate(urls, 1):
        digest = hashlib.sha256(url.encode()).hexdigest()[:16]
        cache = proxy_dir / f"workbuddy-sub-{idx}-{digest}.yaml"
        try:
            if cache.exists() and time.time() - cache.stat().st_mtime < SUB_CACHE_MAX_AGE:
                doc = yaml.safe_load(cache.read_text(encoding="utf-8")) or {}
                if not isinstance(doc, dict) or not isinstance(doc.get("proxies"), list):
                    raise ValueError("订阅缓存格式无效")
            else:
                doc = fetch_subscription(url)
                atomic_write(cache, yaml.safe_dump(doc, allow_unicode=True, sort_keys=False).encode())
            docs.append(doc)
            log(f"订阅{idx}可用，节点数={len(doc.get('proxies', []))}")
        except Exception as exc:  # noqa: BLE001
            cached = None
            try:
                cached = yaml.safe_load(cache.read_text(encoding="utf-8")) or {}
            except (OSError, ValueError):
                pass
            if isinstance(cached, dict) and isinstance(cached.get("proxies"), list):
                docs.append(cached)
                log(f"订阅{idx}抓取失败，使用缓存，原因={type(exc).__name__}")
            else:
                log(f"订阅{idx}抓取失败且无缓存，原因={type(exc).__name__}")
    return docs


def yaml_bytes(doc: dict[str, Any]) -> bytes:
    return yaml.safe_dump(doc, allow_unicode=True, sort_keys=False).encode()


def load_base_config(proxy_dir: Path, current: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
    """保留 zcode 基线，避免每轮把订阅节点再写回基线造成无限累积。"""
    base_path = proxy_dir / "workbuddy-base.yaml"
    meta_path = proxy_dir / "workbuddy-manager-meta.json"
    meta = read_json(meta_path, {})
    managed = {str(name) for name in meta.get("managedNodeNames", [])} if isinstance(meta, dict) else set()
    candidate = copy.deepcopy(current)
    strip_overlay(candidate)
    if managed:
        candidate["proxies"] = [
            node for node in candidate.get("proxies", []) or []
            if not (isinstance(node, dict) and str(node.get("name", "")) in managed)
        ]
    if base_path.exists():
        try:
            base = yaml.safe_load(base_path.read_text(encoding="utf-8")) or {}
        except (OSError, yaml.YAMLError):
            base = {}
        if not isinstance(base, dict):
            base = {}
    else:
        base = {}
    if not base or yaml_bytes(base) != yaml_bytes(candidate):
        base = candidate
        atomic_write(base_path, yaml_bytes(base))
    return copy.deepcopy(base), managed


def save_manager_meta(proxy_dir: Path, managed_names: set[str]) -> None:
    atomic_write(
        proxy_dir / "workbuddy-manager-meta.json",
        json.dumps({"schema": 1, "managedNodeNames": sorted(managed_names)}, ensure_ascii=False, indent=2).encode(),
    )


def load_bad_nodes(proxy_dir: Path) -> dict[str, float]:
    raw = read_json(proxy_dir / "workbuddy-node-health.json", {})
    now = time.time()
    bad = raw.get("bad", {}) if isinstance(raw, dict) else {}
    return {str(name): float(until) for name, until in bad.items() if float(until) > now}


def save_bad_nodes(proxy_dir: Path, bad: dict[str, float]) -> None:
    atomic_write(proxy_dir / "workbuddy-node-health.json", json.dumps({"bad": bad}, ensure_ascii=False, indent=2).encode())


def node_net_key(node: dict[str, Any]) -> str:
    server = str(node.get("server", "")).strip()
    port = str(node.get("port", "")).strip()
    username = str(node.get("username", "")).strip()
    # 共享代理服务的不同用户名通常对应不同出口 IP；普通节点按 /24 隔离。
    if username:
        return f"endpoint:{server}:{port}:{username}"
    try:
        addr = ipaddress.ip_address(server)
    except ValueError:
        try:
            addr = ipaddress.ip_address(socket.gethostbyname(server))
        except OSError:
            return f"host:{server}:{port}"
    if addr.version == 6:
        return "v6:" + ":".join(addr.exploded.split(":")[:2])
    parts = str(addr).split(".")
    return ".".join(parts[:3]) + ".0/24"


def strip_overlay(doc: dict[str, Any]) -> None:
    doc["proxy-groups"] = [
        group for group in doc.get("proxy-groups", []) or []
        if not (isinstance(group, dict) and str(group.get("name", "")).startswith("wb-eg-"))
    ]
    doc["listeners"] = [
        listener for listener in doc.get("listeners", []) or []
        if not (isinstance(listener, dict) and str(listener.get("name", "")).startswith("wb-"))
    ]


def reserved_zcode_nodes(doc: dict[str, Any]) -> set[str]:
    reserved: set[str] = set()
    for group in doc.get("proxy-groups", []) or []:
        if not isinstance(group, dict):
            continue
        if str(group.get("name", "")).startswith("eg-zai-"):
            reserved.update(str(name) for name in group.get("proxies", []) or [] if name != "AUTO")
    return reserved


def reserved_zcode_networks(doc: dict[str, Any], reserved_names: set[str]) -> set[str]:
    networks: set[str] = set()
    for node in doc.get("proxies", []) or []:
        if isinstance(node, dict) and str(node.get("name", "")) in reserved_names:
            networks.add(node_net_key(node))
    return networks


def read_status(data_dir: Path, excluded: set[str] | None = None) -> tuple[list[str], dict[str, dict[str, Any]]]:
    excluded = {"workbuddy-status.json", "workbuddy-proxy-state.json"} | (excluded or set())
    snapshot = read_json(data_dir / "workbuddy-status.json", {})
    rows: dict[str, dict[str, Any]] = {}
    if isinstance(snapshot, dict):
        for row in snapshot.get("accounts", []) or []:
            if isinstance(row, dict) and row.get("path"):
                rows[Path(str(row["path"])).name] = row
    try:
        for entry in data_dir.iterdir():
            if (entry.is_file() and entry.name.startswith("workbuddy")
                    and entry.name.endswith(".json")
                    and entry.name not in excluded):
                rows.setdefault(entry.name, {})
    except OSError:
        pass
    return sorted(rows), rows


def account_paths(data_dir: Path, proxy_cfg: dict[str, Any], snapshot: dict[str, dict[str, Any]]) -> tuple[list[str], dict[str, dict[str, Any]]]:
    preallocated = {Path(str(value)).name for value in proxy_cfg.get("preallocatePaths", []) or []}
    paths: dict[str, dict[str, Any]] = {}
    for path, row in snapshot.items():
        # Disabled/invalid accounts do not consume scarce proxy slots unless the
        # path is explicitly reserved for the next QR login.
        if str(row.get("state", "")) in {"disabled", "auth_invalid", "expired"} and path not in preallocated:
            continue
        paths[path] = row
    for path in preallocated:
        if path.startswith("workbuddy") and path.endswith(".json"):
            paths.setdefault(path, {})
    return sorted(paths), paths


def expiry_key(path: str, row: dict[str, Any], preallocated: set[str]) -> tuple[int, int, str]:
    quota = int(row.get("quotaExpiresAt") or 0)
    token = int(row.get("tokenExpiresAt") or 0)
    if quota > 0:
        return (0, quota, path)
    if token > 0:
        return (1, token, path)
    return (2, 0 if path in preallocated else 1, path)


def port_list(proxy_cfg: dict[str, Any], count: int) -> list[int]:
    configured = [int(value) for value in proxy_cfg.get("listenerPorts", []) or []]
    if configured:
        return [port for port in configured if 1 <= port <= 65535][:count]
    return list(range(DEFAULT_PORT_START, DEFAULT_PORT_START + max(count, DEFAULT_PORT_COUNT)))[:count]


def controller_nodes(ctrl: str) -> dict[str, Any]:
    data = controller_json(ctrl, "/proxies", timeout=15)
    return data.get("proxies", {}) if isinstance(data, dict) else {}


def node_alive(ctrl: str, name: str, info: dict[str, Any]) -> bool:
    if info.get("alive") is False:
        return False
    # Existing mihomo instances already probe the node groups every 60s. For a
    # newly merged node, absence from /proxies means it will be checked after reload.
    return True


def listener_probe(port: int) -> bool:
    for attempt in range(4):
        try:
            result = subprocess.run(
                ["curl", "-fsS", "--noproxy", "", "-m", "8", "-x", f"http://127.0.0.1:{port}", DEFAULT_HEALTH_URL, "-o", os.devnull],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=12,
            )
            if result.returncode == 0:
                return True
        except (OSError, subprocess.TimeoutExpired):
            pass
        if attempt < 3:
            time.sleep(2)
    return False


def hot_reload(ctrl: str, home_config: Path) -> None:
    controller_json(ctrl, "/configs?force=true", "PUT", {"path": str(home_config)}, timeout=30)


def write_state(path: Path, mode: str, assignments: dict[str, str], nodes: dict[str, str], paused: dict[str, str], requested: int, available: int, serial_path: str = "") -> None:
    payload = {
        "schema": STATE_SCHEMA,
        "updatedAt": int(time.time()),
        "enabled": mode != "disabled",
        "mode": mode,
        "assignments": assignments,
        "nodes": nodes,
        "paused": paused,
        "serialPath": serial_path,
        "available": available,
        "requested": requested,
    }
    atomic_write(path, json.dumps(payload, ensure_ascii=False, indent=2).encode())


def run(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir).expanduser()
    proxy_dir = Path(args.proxy_dir).expanduser()
    gateway_config = Path(args.gateway_config).expanduser()
    mihomo_config = Path(args.mihomo_config).expanduser()
    home_config = Path(args.home_config).expanduser()
    ctrl = args.controller
    runtime = read_json(gateway_config, {})
    proxy_cfg = runtime.get("proxy") if isinstance(runtime, dict) else {}
    proxy_cfg = proxy_cfg if isinstance(proxy_cfg, dict) else {}
    state_raw = str(proxy_cfg.get("stateFile") or "workbuddy-proxy-state.json")
    state_path = Path(state_raw).expanduser() if os.path.isabs(state_raw) else data_dir / state_raw
    lock_path = proxy_dir / ".workbuddy-proxy-manager.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)

    try:
        with open(lock_path, "w", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not proxy_cfg.get("enabled", False):
                if mihomo_config.exists():
                    current = yaml.safe_load(mihomo_config.read_text(encoding="utf-8")) or {}
                    if isinstance(current, dict):
                        doc, _ = load_base_config(proxy_dir, current)
                        strip_overlay(doc)
                        raw = yaml_bytes(doc)
                        if not args.dry_run:
                            atomic_write(mihomo_config, raw)
                            home_config.parent.mkdir(parents=True, exist_ok=True)
                            shutil.copyfile(mihomo_config, home_config)
                            try:
                                hot_reload(ctrl, home_config)
                            except Exception as exc:  # noqa: BLE001
                                log(f"关闭代理后的 mihomo 热载失败，下一轮重试，原因={type(exc).__name__}")
                if not args.dry_run:
                    write_state(state_path, "disabled", {}, {}, {}, 0, 0)
                log("代理开关=关闭，WorkBuddy listener 已清理")
                return 0

            if not mihomo_config.exists():
                raise RuntimeError(f"mihomo 配置不存在: {mihomo_config}")
            current_doc = yaml.safe_load(mihomo_config.read_text(encoding="utf-8")) or {}
            if not isinstance(current_doc, dict):
                raise RuntimeError("mihomo 配置不是 YAML 对象")
            base_doc, previous_managed = load_base_config(proxy_dir, current_doc)
            strip_overlay(base_doc)
            _, status_rows = read_status(data_dir, {state_path.name})
            paths, rows = account_paths(data_dir, proxy_cfg, dict(status_rows))
            requested = len(paths)
            preallocated = {Path(str(value)).name for value in proxy_cfg.get("preallocatePaths", []) or []}
            base_nodes = [node for node in base_doc.get("proxies", []) or [] if isinstance(node, dict)]
            subscriptions = subscription_docs(proxy_dir, [str(url).strip() for url in proxy_cfg.get("subscriptionUrls", []) or [] if str(url).strip()])
            nodes = merge_nodes(base_nodes, subscriptions)
            base_names = {str(node.get("name", "")) for node in base_nodes}
            managed_names = {str(node.get("name", "")) for node in nodes if str(node.get("name", "")) not in base_names}
            reserved = reserved_zcode_nodes(base_doc)
            reserved_networks = reserved_zcode_networks(base_doc, reserved)
            bad_nodes = load_bad_nodes(proxy_dir)
            info = controller_nodes(ctrl)
            candidates: list[tuple[str, dict[str, Any], str]] = []
            used_networks: set[str] = set(reserved_networks)
            for node in nodes:
                name = str(node.get("name", ""))
                if not name or name in reserved or name in bad_nodes:
                    continue
                details = info.get(name, {}) if isinstance(info, dict) else {}
                if not node_alive(ctrl, name, details):
                    continue
                network = node_net_key(node)
                if network in used_networks:
                    continue
                candidates.append((name, node, network))
                used_networks.add(network)

            previous = read_json(state_path, {})
            previous_nodes = previous.get("nodes", {}) if isinstance(previous, dict) else {}
            previous_assignments = previous.get("assignments", {}) if isinstance(previous, dict) else {}
            # Retain a healthy node/port where possible, preventing every manager
            # tick from changing an account's egress IP.
            free_candidates = {name for name, _, _ in candidates}
            retained: dict[str, tuple[str, int]] = {}
            used_ports: set[int] = set()
            used_nodes: set[str] = set()
            for path in sorted(paths):
                node_name = str(previous_nodes.get(path, ""))
                old_url = str(previous_assignments.get(path, ""))
                try:
                    old_port = int(urllib.parse.urlparse(old_url).port or 0)
                except ValueError:
                    old_port = 0
                if node_name in free_candidates and old_port > 0 and old_port not in used_ports:
                    retained[path] = (node_name, old_port)
                    used_ports.add(old_port)
                    used_nodes.add(node_name)
                    free_candidates.remove(node_name)

            ports = port_list(proxy_cfg, requested)
            sorted_paths = sorted(paths, key=lambda path: expiry_key(path, rows.get(path, {}), preallocated))
            slot_count = min(len(sorted_paths), len(ports), len(candidates))
            if args.dry_run:
                log(f"代理预览：账号={requested}，候选独立网段={len(candidates)}，计划分配={slot_count}，计划暂停={max(0, requested-slot_count)}")
                return 0

            doc = copy.deepcopy(base_doc)
            doc["proxies"] = nodes
            wb_groups = doc.setdefault("proxy-groups", [])
            wb_listeners = doc.setdefault("listeners", [])
            assignments: dict[str, str] = {}
            node_assignments: dict[str, str] = {}
            paused: dict[str, str] = {}
            assigned: list[tuple[str, str, int]] = []
            remaining_candidates = [(name, node, net) for name, node, net in candidates if name not in used_nodes]
            remaining_ports = [port for port in ports if port not in used_ports]
            for path in sorted_paths:
                if path in retained:
                    node_name, port = retained[path]
                elif remaining_candidates and remaining_ports and len(assigned) < slot_count:
                    node_name = remaining_candidates.pop(0)[0]
                    port = remaining_ports.pop(0)
                else:
                    continue
                group_name = f"wb-eg-{len(assigned) + 1:02d}"
                listener_name = f"wb-{len(assigned) + 1:02d}-egress"
                wb_groups.append({"name": group_name, "type": "fallback", "proxies": [node_name], "url": DEFAULT_HEALTH_URL, "interval": 60, "timeout": 5000, "lazy": False})
                wb_listeners.append({"name": listener_name, "type": "mixed", "port": port, "listen": "127.0.0.1", "proxy": group_name, "udp": False})
                endpoint = f"http://127.0.0.1:{port}"
                assignments[path] = endpoint
                node_assignments[path] = node_name
                uid = str(rows.get(path, {}).get("uid", "")).strip()
                if uid:
                    assignments["uid:" + uid] = endpoint
                    node_assignments["uid:" + uid] = node_name
                assigned.append((path, node_name, port))
            assigned_paths = {path for path, _, _ in assigned}
            for path in sorted_paths:
                if path in assigned_paths:
                    continue
                reason = "独立健康节点不足，账号暂停"
                paused[path] = reason
                uid = str(rows.get(path, {}).get("uid", "")).strip()
                if uid:
                    paused["uid:" + uid] = reason

            raw = yaml.safe_dump(doc, allow_unicode=True, sort_keys=False).encode()
            atomic_write(mihomo_config, raw)
            save_manager_meta(proxy_dir, managed_names)
            home_config.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(mihomo_config, home_config)
            hot_reload(ctrl, home_config)

            # Only report proxy mode for listeners that pass an end-to-end probe.
            for path, node_name, port in list(assigned):
                if listener_probe(port):
                    continue
                bad_nodes[node_name] = time.time() + BAD_NODE_TTL
                endpoint = assignments.pop(path, "")
                node_assignments.pop(path, None)
                if endpoint:
                    uid = str(rows.get(path, {}).get("uid", "")).strip()
                    if uid:
                        assignments.pop("uid:" + uid, None)
                        node_assignments.pop("uid:" + uid, None)
                reason = "listener 端到端探测失败，账号暂停"
                paused[path] = reason
                uid = str(rows.get(path, {}).get("uid", "")).strip()
                if uid:
                    paused["uid:" + uid] = reason
                log(f"账号路径={path} 出口探测失败，已暂停")

            active_endpoints = [key for key in assignments if not key.startswith("uid:")]
            if active_endpoints:
                mode = "proxy"
            else:
                mode = "serial"
                # No listener is usable: serial fallback serves all eligible paths.
                assignments = {}
                node_assignments = {}
                paused = {}
            serial_path = sorted_paths[0] if sorted_paths else ""
            write_state(state_path, mode, assignments, node_assignments, paused, requested, len(active_endpoints), serial_path)
            save_bad_nodes(proxy_dir, bad_nodes)
            log(f"代理模式={mode}，账号={requested}，独立出口={len(active_endpoints)}，暂停={len([key for key in paused if not key.startswith('uid:')])}")
            return 0
    except BlockingIOError:
        log("已有另一轮代理管理运行中，跳过")
        return 0
    except Exception as exc:  # noqa: BLE001
        log(f"代理管理失败，保留上一份状态，原因={type(exc).__name__}: {str(exc)[:180]}")
        return 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=os.environ.get("WB_DATA_DIR", str(DEFAULT_DATA_DIR)))
    parser.add_argument("--proxy-dir", default=os.environ.get("WB_PROXY_DIR", str(DEFAULT_PROXY_DIR)))
    parser.add_argument("--gateway-config", default=os.environ.get("WB_GATEWAY_CONFIG", ""))
    parser.add_argument("--mihomo-config", default=os.environ.get("WB_MIHOME_CONFIG", str(DEFAULT_CONFIG)))
    parser.add_argument("--home-config", default=os.environ.get("WB_HOME_CONFIG", str(DEFAULT_HOME_CONFIG)))
    parser.add_argument("--controller", default=os.environ.get("WB_MIHOME_CTRL", DEFAULT_CONTROLLER))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if not args.gateway_config:
        args.gateway_config = str(Path(args.data_dir) / "config.json")
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
