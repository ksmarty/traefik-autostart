"""Traefik Autostart controller.

A small FastAPI service that starts Docker containers when the Traefik plugin
reports a request for their host, and stops them again after inactivity.

It talks directly to the Docker Engine API over the Unix socket and to Traefik's
rawdata API over HTTP, so the Docker CLI is not required.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import re
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from sse_starlette.sse import EventSourceResponse

log = logging.getLogger("autostart")

TEMPLATES_DIR = Path(__file__).with_name("templates")

INACTIVITY_INTERVAL = 30.0  # seconds between inactivity sweeps
SYNC_INTERVAL = 10.0  # seconds between SSE container-list pushes
HEALTH_POLL_INTERVAL = 0.5  # seconds between health checks while starting
TRAEFIK_WAIT_INTERVAL = 0.5  # seconds between Traefik rawdata polls
TRAEFIK_WAIT_TIMEOUT = 15.0  # seconds to wait for Traefik to register a backend
DEFAULT_STOP_DELAY = 600.0  # seconds (10m)
SSE_KEEPALIVE = 25.0  # seconds
EVENT_HISTORY_SIZE = 100
DOCKER_STOP_TIMEOUT = 10  # seconds before Docker sends SIGKILL


# ─── Build metadata ──────────────────────────────────────────────────────────


def _build_metadata() -> tuple[str, str, str, str]:
    version = os.getenv("AUTOSTART_VERSION", "").strip()
    if not version:
        try:
            version = Path(__file__).with_name("VERSION").read_text().strip()
        except OSError:
            version = "dev"
    revision = os.getenv("AUTOSTART_REVISION", "").strip() or "unknown"
    created = os.getenv("AUTOSTART_CREATED", "").strip()
    source = os.getenv("AUTOSTART_SOURCE", "").strip() or "https://github.com/ksmarty/traefik-autostart"
    return version, revision, created, source


APP_VERSION, APP_REVISION, APP_CREATED, APP_SOURCE = _build_metadata()


# ─── Settings ────────────────────────────────────────────────────────────────


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError:
        log.warning("ignoring invalid %s=%r, using %s", name, raw, default)
        return default


@dataclass(frozen=True)
class Settings:
    traefik_url: str = "http://traefik:8080"
    docker_socket: str = "/var/run/docker.sock"
    token: str = ""
    stop_on_startup: bool = False
    start_timeout: float = 60.0

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            traefik_url=os.getenv("TRAEFIK_API_URL", cls.traefik_url).rstrip("/"),
            docker_socket=os.getenv("DOCKER_SOCKET", cls.docker_socket),
            token=os.getenv("CONTROLLER_TOKEN", cls.token),
            stop_on_startup=_env_bool("STOP_ON_STARTUP", cls.stop_on_startup),
            start_timeout=_env_float("START_TIMEOUT", cls.start_timeout),
        )


# ─── Docker Engine client ────────────────────────────────────────────────────


class DockerError(RuntimeError):
    """A Docker Engine API call failed."""


def is_managed(labels: dict[str, str]) -> bool:
    return labels.get("autostart.enable") == "true" or bool(labels.get("autostart.group"))


@dataclass(frozen=True)
class Container:
    name: str
    id: str
    status: str  # Docker State.Status (running, exited, ...)
    health: str  # Docker health status, or status when no healthcheck exists
    labels: dict[str, str]
    started_at: datetime | None = None  # Docker State.StartedAt when running

    @property
    def short_id(self) -> str:
        return self.id[:12]

    @property
    def group(self) -> str:
        return self.labels.get("autostart.group", "")

    @property
    def service(self) -> str:
        return self.labels.get("com.docker.compose.service", self.name)

    @property
    def project(self) -> str:
        return self.labels.get("com.docker.compose.project", "")

    @property
    def stop_delay(self) -> str:
        return self.labels.get("autostart.stop-delay", "not set")


def _parse_docker_time(value: Any) -> datetime | None:
    """Parse Docker's RFC3339 timestamps (which may carry nanoseconds)."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # fromisoformat accepts at most microseconds; trim nanosecond precision.
    text = re.sub(r"(\.\d{6})\d+", r"\1", text)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _parse_inspect(data: dict[str, Any]) -> Container:
    state = data.get("State") or {}
    status = state.get("Status") or "unknown"
    health = (state.get("Health") or {}).get("Status") or status
    return Container(
        name=(data.get("Name") or "").lstrip("/"),
        id=data.get("Id") or "",
        status=status,
        health=health,
        labels=(data.get("Config") or {}).get("Labels") or {},
        started_at=_parse_docker_time(state.get("StartedAt")),
    )


class DockerClient:
    """Async Docker Engine API client over the Unix socket."""

    def __init__(self, socket_path: str, transport: httpx.AsyncBaseTransport | None = None):
        if transport is None:
            transport = httpx.AsyncHTTPTransport(uds=socket_path)
        self._client = httpx.AsyncClient(
            transport=transport,
            base_url="http://docker",
            timeout=httpx.Timeout(30.0, connect=5.0),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            return await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise DockerError(f"{method} {path}: {exc}") from exc

    async def inspect(self, name: str) -> Container | None:
        resp = await self._request("GET", f"/containers/{quote(name, safe='')}/json")
        if resp.status_code == 404:
            return None
        if resp.status_code >= 400:
            raise DockerError(f"inspect {name}: HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            return _parse_inspect(resp.json())
        except (ValueError, KeyError, TypeError) as exc:
            raise DockerError(f"inspect {name}: invalid response: {exc}") from exc

    async def list_managed(self) -> list[Container]:
        """Return every managed container, with health resolved via inspect."""
        resp = await self._request("GET", "/containers/json", params={"all": "1"})
        if resp.status_code >= 400:
            raise DockerError(f"list containers: HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            items = resp.json()
        except ValueError as exc:
            raise DockerError(f"list containers: invalid response: {exc}") from exc

        names = []
        for item in items:
            labels = item.get("Labels") or {}
            if not is_managed(labels):
                continue
            item_names = item.get("Names") or []
            if item_names:
                names.append(item_names[0].lstrip("/"))

        results = await asyncio.gather(
            *(self.inspect(name) for name in names), return_exceptions=True
        )
        containers: list[Container] = []
        for name, result in zip(names, results):
            if isinstance(result, Container):
                containers.append(result)
            elif isinstance(result, Exception):
                # The container may have been removed since the list call.
                log.warning("cannot inspect managed container %s: %s", name, result)
        return containers

    async def start(self, name: str) -> None:
        resp = await self._request("POST", f"/containers/{quote(name, safe='')}/start")
        # 204 = started, 304 = already running.
        if resp.status_code not in (204, 304):
            raise DockerError(f"start {name}: HTTP {resp.status_code}: {resp.text[:200]}")

    async def stop(self, name: str) -> None:
        resp = await self._request(
            "POST",
            f"/containers/{quote(name, safe='')}/stop",
            params={"t": DOCKER_STOP_TIMEOUT},
        )
        # 204 = stopped, 304 = already stopped.
        if resp.status_code not in (204, 304):
            raise DockerError(f"stop {name}: HTTP {resp.status_code}: {resp.text[:200]}")


# ─── Traefik client ──────────────────────────────────────────────────────────


class TraefikClient:
    """Async Traefik API client."""

    def __init__(
        self,
        base_url: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self.base_url = base_url
        self._client = httpx.AsyncClient(
            base_url=base_url,
            transport=transport,
            timeout=httpx.Timeout(10.0, connect=3.0),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def rawdata(self) -> dict[str, Any]:
        resp = await self._client.get("/api/rawdata")
        resp.raise_for_status()
        return resp.json()


_HOST_CALL_RE = re.compile(r"Host\(([^)]*)\)")
_HOST_TOKEN_RE = re.compile(r"[`\"]([^`\"]+)[`\"]")


def rule_hosts(rule: str) -> set[str]:
    """Extract lowercase hostnames from a Traefik Host(...) router rule."""
    hosts: set[str] = set()
    for args in _HOST_CALL_RE.findall(rule or ""):
        for host in _HOST_TOKEN_RE.findall(args):
            host = host.strip().lower()
            if host:
                hosts.add(host)
    return hosts


def _slug(name: str) -> str:
    return name.rsplit("@", 1)[0] if "@" in name else name


_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([smhd]?)\s*$")
_DURATION_MULTIPLIERS = {"": 1.0, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def parse_duration(value: str | None, default: float = DEFAULT_STOP_DELAY) -> float:
    """Parse labels like '30s', '5m', '2h', '1d' (or bare seconds) into seconds."""
    if not value:
        return default
    match = _DURATION_RE.match(value.lower())
    if not match:
        log.warning("invalid duration %r, using %ss", value, default)
        return default
    seconds = float(match.group(1)) * _DURATION_MULTIPLIERS[match.group(2)]
    return seconds if seconds > 0 else default


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ─── Controller ──────────────────────────────────────────────────────────────


class Controller:
    def __init__(self, docker: Any, traefik: Any, settings: Settings):
        self.docker = docker
        self.traefik = traefik
        self.settings = settings

        self.starting: set[str] = set()  # containers currently being started
        self.start_times: dict[str, datetime] = {}
        self.last_request: dict[str, datetime] = {}
        self.tasks: dict[str, asyncio.Task] = {}  # key -> activation task
        self.progress: dict[str, dict[str, str]] = {}  # container -> current start stage

        self.subscribers: set[asyncio.Queue] = set()
        self.history: deque[dict] = deque(maxlen=EVENT_HISTORY_SIZE)
        self._index_html = (TEMPLATES_DIR / "index.html").read_text()

    # ── events ───────────────────────────────────────────────────────────────

    async def broadcast(self, event: dict) -> None:
        """Send an event to every SSE client and keep recent ones for new pages."""
        event.setdefault("timestamp", _utcnow().isoformat())
        if event.get("type") != "sync":
            self.history.append(event)
        for queue in tuple(self.subscribers):
            queue.put_nowait(event)

    async def event_generator(self):
        queue: asyncio.Queue = asyncio.Queue()
        self.subscribers.add(queue)
        try:
            yield json.dumps({"type": "ping"})
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=SSE_KEEPALIVE)
                except asyncio.TimeoutError:
                    yield json.dumps({"type": "ping"})
                    continue
                yield json.dumps(event)
        finally:
            self.subscribers.discard(queue)

    def index_html(self) -> str:
        return self._index_html

    # ── views ────────────────────────────────────────────────────────────────

    def view(self, container: Container) -> dict[str, Any]:
        if container.name in self.starting:
            status = "starting"
        else:
            status = container.status
        last = self.last_request.get(container.name)
        prog = self.progress.get(container.name) if container.name in self.starting else None
        return {
            "name": container.name,
            "short_id": container.short_id,
            "status": status,
            "health": container.health,
            "stop_delay": container.stop_delay,
            "last_request": last.isoformat() if last else None,
            "service": container.service,
            "project": container.project,
            "group": container.group,
            "phase": prog["phase"] if prog else None,
            "message": prog["message"] if prog else None,
        }

    async def list_views(self) -> list[dict[str, Any]]:
        containers = await self.docker.list_managed()
        return [self.view(c) for c in containers]

    async def require_managed(self, name: str) -> Container:
        container = await self.docker.inspect(name)
        if container is None or not is_managed(container.labels):
            raise HTTPException(status_code=404, detail=f"Managed container not found: {name}")
        return container

    def group_status(self, members: list[Container]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for c in members:
            if c.name in self.starting:
                item: dict[str, Any] = {"name": c.name, "status": "starting"}
                prog = self.progress.get(c.name)
                if prog:
                    item["phase"] = prog["phase"]
                    item["message"] = prog["message"]
                item["health"] = c.health
                result.append(item)
            elif c.status == "running":
                result.append({"name": c.name, "status": "ready"})
            else:
                result.append({"name": c.name, "status": c.status})
        return result

    async def set_progress(self, name: str, phase: str, message: str, *, broadcast: bool = True) -> None:
        """Record the current start stage for a container and notify SSE clients."""
        previous = self.progress.get(name)
        if previous and previous.get("phase") == phase and previous.get("message") == message:
            return
        self.progress[name] = {"phase": phase, "message": message}
        if broadcast:
            await self.broadcast(
                {
                    "type": "progress",
                    "container": name,
                    "phase": phase,
                    "message": message,
                }
            )

    def activation_progress(
        self, container: Container, members: list[Container]
    ) -> tuple[str, str]:
        """Pick the most relevant current progress message for a 202 /wake body."""
        ordered = [container] + [c for c in members if c.name != container.name]
        for c in ordered:
            if c.name in self.starting:
                prog = self.progress.get(c.name)
                if prog:
                    return prog.get("phase", "starting"), prog.get("message", f"Starting {c.name}\u2026")
        if container.name in self.starting:
            return "starting", f"Starting {container.name}\u2026"
        return "starting", f"Starting containers for {container.service}\u2026"

    # ── container discovery ──────────────────────────────────────────────────

    async def find_container_by_host(
        self, host: str
    ) -> tuple[Container | None, list[Container]]:
        """Resolve a Host header to a managed container.

        First matches explicit router rules in container labels, then falls back
        to Traefik's runtime router -> service mapping.
        """
        host = host.strip().lower()
        managed = await self.docker.list_managed()

        for c in managed:
            for key, value in c.labels.items():
                if (
                    key.startswith("traefik.http.routers.")
                    and key.endswith(".rule")
                    and host in rule_hosts(value)
                ):
                    return c, managed

        try:
            data = await self.traefik.rawdata()
        except Exception as exc:
            log.warning("Traefik API query failed: %s", exc)
            return None, managed

        routers = data.get("routers") or {}
        services = data.get("services") or {}
        for router_name, router in routers.items():
            if host not in rule_hosts(router.get("rule", "")):
                continue
            service_slug = _slug(router.get("service", ""))
            router_slug = _slug(router_name)
            slugs = {s for s in (service_slug, router_slug) if s}

            # Prefer an explicit traefik.http.services.<slug>.* label.
            for c in managed:
                if any(
                    key.startswith(f"traefik.http.services.{slug}.")
                    for slug in slugs
                    for key in c.labels
                ):
                    return c, managed
            # Fall back to container / compose service name matching the slug.
            for c in managed:
                if c.name in slugs or c.service in slugs:
                    return c, managed

        log.info("no managed container found for host=%s", host)
        return None, managed

    # ── starting / stopping ──────────────────────────────────────────────────

    async def wait_healthy(
        self,
        name: str,
        timeout: float | None = None,
        on_poll: Any | None = None,
    ) -> bool:
        """Wait until the container is running and past its healthcheck start period."""
        timeout = self.settings.start_timeout if timeout is None else timeout
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            container = await self.docker.inspect(name)
            if container is None:
                return False
            if on_poll is not None:
                try:
                    result = on_poll(container)
                    if asyncio.iscoroutine(result):
                        await result
                except Exception as exc:
                    log.debug("health poll callback failed for %s: %s", name, exc)
            if container.status == "running" and container.health != "starting":
                return True
            if container.status in ("exited", "dead"):
                return False
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(HEALTH_POLL_INTERVAL)

    async def wait_for_traefik_backend(
        self, host: str, on_poll: Any | None = None
    ) -> bool:
        """Wait until Traefik reports at least one UP server for host's router."""
        deadline = asyncio.get_running_loop().time() + TRAEFIK_WAIT_TIMEOUT
        host = host.lower()
        while True:
            info: dict[str, Any] = {
                "router_found": False,
                "server_statuses": [],
                "error": None,
            }
            try:
                data = await self.traefik.rawdata()
            except Exception as exc:
                log.debug("Traefik rawdata poll failed: %s", exc)
                data = None
                info["error"] = str(exc)
            if data:
                services = data.get("services") or {}
                for router in (data.get("routers") or {}).values():
                    if host not in rule_hosts(router.get("rule", "")):
                        continue
                    info["router_found"] = True
                    service_name = router.get("service", "")
                    for key in (service_name, f"{service_name}@docker"):
                        servers = (
                            (services.get(key) or {}).get("loadBalancer") or {}
                        ).get("servers") or []
                        if servers:
                            info["server_statuses"] = [
                                str(s.get("status") or "UNKNOWN") for s in servers
                            ]
                            if any(s.get("status") == "UP" for s in servers):
                                if on_poll is not None:
                                    try:
                                        result = on_poll(info)
                                        if asyncio.iscoroutine(result):
                                            await result
                                    except Exception:
                                        pass
                                return True
                            break
            if on_poll is not None:
                try:
                    result = on_poll(info)
                    if asyncio.iscoroutine(result):
                        await result
                except Exception:
                    pass
            if asyncio.get_running_loop().time() >= deadline:
                log.warning("Traefik did not register a backend for %s in time", host)
                return False
            await asyncio.sleep(TRAEFIK_WAIT_INTERVAL)

    def _health_reporter(self, name: str):
        async def report(container: Container) -> None:
            if container.status != "running":
                await self.set_progress(
                    name,
                    "starting",
                    f"{name} is {container.status}; waiting for it to run\u2026",
                )
            elif container.health == "starting":
                await self.set_progress(
                    name,
                    "healthcheck",
                    f"{name} is running; waiting for its health check\u2026",
                )
            elif container.health == "unhealthy":
                await self.set_progress(
                    name,
                    "healthcheck",
                    f"{name} is running but its health check is unhealthy\u2026",
                )
        return report

    async def _track_health(self, name: str) -> bool:
        healthy = await self.wait_healthy(name, on_poll=self._health_reporter(name))
        if not healthy:
            return False
        updated = None
        try:
            updated = await self.docker.inspect(name)
        except Exception:
            pass
        health = updated.health if updated else "healthy"
        if health == "running":
            message = f"{name} is running (no health check)\u2026"
        else:
            message = f"{name} is running (health: {health})\u2026"
        await self.set_progress(name, "healthy", message)
        return True

    def _spawn_activation(
        self,
        key: str,
        target: Container | None,
        host: str,
        to_start: list[Container],
    ) -> None:
        now = _utcnow()
        for c in to_start:
            self.starting.add(c.name)
            self.start_times[c.name] = now
            self.progress[c.name] = {
                "phase": "queued",
                "message": f"Queued to start {c.name}\u2026",
            }

        task = asyncio.create_task(self._activate(key, target, host, to_start))
        self.tasks[key] = task

        def _cleanup(done: asyncio.Task, k: str = key) -> None:
            if self.tasks.get(k) is done:
                self.tasks.pop(k, None)

        task.add_done_callback(_cleanup)

    async def _activate(
        self,
        key: str,
        target: Container | None,
        host: str,
        to_start: list[Container],
    ) -> None:
        target_name = target.name if target else None

        async def start_one(c: Container) -> bool:
            is_target = c.name == target_name
            try:
                await self.set_progress(
                    c.name, "starting", f"Requesting Docker start for {c.name}\u2026"
                )
                await self.docker.start(c.name)
                await self.set_progress(
                    c.name,
                    "starting",
                    f"Docker start requested for {c.name}; waiting for it to run\u2026",
                )
                healthy = await self._track_health(c.name)
                if not healthy:
                    detail = "container did not become healthy in time"
                    try:
                        current = await self.docker.inspect(c.name)
                    except Exception:
                        current = None
                    if current is not None:
                        detail = f"status={current.status}, health={current.health}"
                    raise DockerError(f"{c.name} is not healthy ({detail})")
                if is_target:
                    await self.set_progress(
                        c.name,
                        "traefik",
                        f"Waiting for Traefik to route {host} to {c.name}\u2026",
                    )

                    async def report_traefik(info: dict[str, Any]) -> None:
                        if info.get("error"):
                            message = (
                                f"Traefik API unavailable while waiting for {host}; retrying\u2026"
                            )
                        elif not info.get("router_found"):
                            message = f"Traefik has no router for {host} yet; waiting\u2026"
                        elif info.get("server_statuses"):
                            statuses = ", ".join(info["server_statuses"])
                            message = f"Traefik backend for {host}: {statuses}\u2026"
                        else:
                            message = (
                                f"Traefik router found for {host}; waiting for backend servers\u2026"
                            )
                        await self.set_progress(c.name, "traefik", message)

                    registered = await self.wait_for_traefik_backend(
                        host, on_poll=report_traefik
                    )
                    if registered:
                        await self.set_progress(
                            c.name,
                            "traefik",
                            f"Traefik backend is up for {host}\u2026",
                        )
                self.starting.discard(c.name)
                updated = None
                try:
                    updated = await self.docker.inspect(c.name)
                except Exception as exc:
                    log.warning("inspect after start failed for %s: %s", c.name, exc)
                await self.broadcast(
                    {
                        "type": "ready",
                        "container": c.name,
                        "message": (
                            f"Container started for host: {host}"
                            if is_target
                            else f"Container started as part of group '{c.group}'"
                        ),
                        "state": self.view(updated) if updated else None,
                    }
                )
                return True
            except Exception as exc:
                log.warning("failed to start %s: %s", c.name, exc)
                self.starting.discard(c.name)
                updated = None
                try:
                    updated = await self.docker.inspect(c.name)
                except Exception:
                    pass
                await self.broadcast(
                    {
                        "type": "error",
                        "container": c.name,
                        "message": (
                            f"Failed to start {c.name} for host {host}: {exc}"
                            if is_target
                            else f"Failed to start {c.name} in group '{c.group}': {exc}"
                        ),
                        "state": self.view(updated) if updated else None,
                    }
                )
                return False
            finally:
                self.starting.discard(c.name)
                self.progress.pop(c.name, None)

        try:
            results = await asyncio.gather(
                *(start_one(c) for c in to_start), return_exceptions=True
            )
            failed = [c.name for c, r in zip(to_start, results) if r is not True]
            if failed:
                log.warning("failed to start containers for %s: %s", key, ", ".join(failed))
        finally:
            for c in to_start:
                self.starting.discard(c.name)
                self.start_times.pop(c.name, None)
                self.progress.pop(c.name, None)

    async def wake(self, host: str) -> tuple[int, dict[str, Any]]:
        """Ensure the container(s) serving host are awake. Returns (HTTP status, body)."""
        container, managed = await self.find_container_by_host(host)
        if container is None:
            raise HTTPException(status_code=404, detail=f"No container found for host: {host}")

        now = _utcnow()
        if container.group:
            members = [c for c in managed if c.group == container.group]
            if container not in members:
                members.append(container)
            key = f"group:{container.group}"
        else:
            members = [container]
            key = container.name

        # Every request for any member keeps the whole group's inactivity timer alive.
        for c in members:
            self.last_request[c.name] = now

        all_ready = all(c.status == "running" and c.name not in self.starting for c in members)
        if all_ready and key not in self.tasks:
            group_payload = (
                [{"name": c.name, "status": "ready"} for c in members]
                if container.group
                else []
            )
            return 200, {
                "status": "ok",
                "container": container.name,
                "group": group_payload,
            }

        if key not in self.tasks:
            to_start = [c for c in members if c.status != "running"]
            if not to_start:
                return 200, {
                    "status": "ok",
                    "container": container.name,
                    "group": self.group_status(members) if container.group else [],
                }
            # If the target is already running but a group sibling isn't, nothing to
            # wait on for Traefik; still start the missing members.
            target = container if any(c.name == container.name for c in to_start) else None
            self._spawn_activation(key, target, host, to_start)
            for c in to_start:
                await self.broadcast(
                    {
                        "type": "starting",
                        "container": c.name,
                        "message": (
                            f"Starting container for host: {host}"
                            if c.name == container.name
                            else f"Starting container as part of group '{container.group}'"
                        ),
                        "state": self.view(c),
                    }
                )

        start_time = self.start_times.get(container.name, now)
        elapsed = max(0, int((now - start_time).total_seconds()))
        phase, message = self.activation_progress(container, members)
        return 202, {
            "status": "starting",
            "container": container.name,
            "group_name": container.group,
            "elapsed": elapsed,
            "phase": phase,
            "message": message,
            "group": self.group_status(members),
        }

    # ── manual operations ────────────────────────────────────────────────────

    async def manual_start(self, name: str) -> None:
        container = await self.require_managed(name)
        if container.status == "running" and container.name not in self.starting:
            self.last_request[container.name] = _utcnow()
            return

        now = _utcnow()
        self.last_request[container.name] = now
        self.starting.add(container.name)
        self.start_times[container.name] = now
        self.progress[container.name] = {
            "phase": "queued",
            "message": f"Queued to start {container.name} (manual)\u2026",
        }
        await self.broadcast(
            {
                "type": "starting",
                "container": container.name,
                "message": "Container manually starting",
                "state": self.view(container),
            }
        )
        healthy = False
        reason = "did not become healthy in time"
        try:
            await self.set_progress(
                container.name,
                "starting",
                f"Requesting Docker start for {container.name}\u2026",
            )
            await self.docker.start(container.name)
            await self.set_progress(
                container.name,
                "starting",
                f"Docker start requested for {container.name}; waiting for it to run\u2026",
            )
            healthy = await self._track_health(container.name)
        except Exception as exc:
            log.warning("manual start of %s failed: %s", name, exc)
            reason = str(exc)
            healthy = False
        finally:
            self.starting.discard(container.name)
            self.start_times.pop(container.name, None)

        updated = None
        try:
            updated = await self.docker.inspect(container.name)
        except Exception:
            pass
        self.progress.pop(container.name, None)
        if not healthy:
            await self.broadcast(
                {
                    "type": "error",
                    "container": container.name,
                    "message": f"Failed to start container {name}: {reason}",
                    "state": self.view(updated) if updated else None,
                }
            )
            raise HTTPException(
                status_code=500, detail=f"Failed to start container: {name} ({reason})"
            )

        await self.broadcast(
            {
                "type": "manual_start",
                "container": container.name,
                "message": "Container manually started",
                "state": self.view(updated) if updated else None,
            }
        )

    async def manual_stop(self, name: str) -> None:
        container = await self.require_managed(name)
        if container.status == "running":
            try:
                await self.docker.stop(container.name)
            except Exception as exc:
                log.warning("manual stop of %s failed: %s", name, exc)
                raise HTTPException(status_code=500, detail=f"Failed to stop container: {name}")
        self.last_request.pop(container.name, None)
        updated = None
        try:
            updated = await self.docker.inspect(container.name)
        except Exception:
            pass
        await self.broadcast(
            {
                "type": "manual_stop",
                "container": container.name,
                "message": "Container manually stopped",
                "state": self.view(updated) if updated else None,
            }
        )

    async def stop_group(self, group: str, *, broadcast: bool = True) -> list[str]:
        managed = await self.docker.list_managed()
        running = [c for c in managed if c.group == group and c.status == "running"]
        stopped: list[str] = []
        errors: list[str] = []

        async def stop_one(c: Container) -> None:
            try:
                await self.docker.stop(c.name)
            except Exception as exc:
                log.warning("failed to stop %s: %s", c.name, exc)
                errors.append(c.name)
                return
            self.last_request.pop(c.name, None)
            stopped.append(c.name)
            if broadcast:
                updated = None
                try:
                    updated = await self.docker.inspect(c.name)
                except Exception:
                    pass
                await self.broadcast(
                    {
                        "type": "manual_stop",
                        "container": c.name,
                        "message": f"Stopped as part of group '{group}'",
                        "state": self.view(updated) if updated else None,
                    }
                )

        await asyncio.gather(*(stop_one(c) for c in running))
        if errors:
            raise HTTPException(
                status_code=500, detail=f"Failed to stop: {', '.join(sorted(errors))}"
            )
        return stopped

    # ── background loops ─────────────────────────────────────────────────────

    def _adopt_running(self, managed: list[Container], now: datetime) -> None:
        """Seed timers for running containers with no recorded request.

        ``last_request`` only lives in memory. Without this, recreating the
        controller orphaned every already-running container: no timer existed,
        so ``check_inactivity`` skipped it forever. Use Docker's StartedAt as
        the best known last-activity time; fall back to now if unavailable.
        """
        for c in managed:
            if c.status != "running" or c.name in self.starting:
                continue
            if c.name in self.last_request:
                continue
            started = c.started_at
            if started is None or started > now:
                started = now
            self.last_request[c.name] = started
            log.info(
                "adopted already-running container %s (last activity %s)",
                c.name,
                started.isoformat(),
            )

    async def adopt_running_containers(self) -> None:
        """Called at startup so pre-existing running containers get timers."""
        managed = await self.docker.list_managed()
        self._adopt_running(managed, _utcnow())

    async def check_inactivity(self) -> None:
        """Stop containers (and their groups) that have been idle past stop-delay."""
        managed = await self.docker.list_managed()
        now = _utcnow()
        # Also adopt containers that show up later (e.g. started outside the API).
        self._adopt_running(managed, now)

        units: dict[str, list[Container]] = {}
        for c in managed:
            key = f"group:{c.group}" if c.group else f"container:{c.name}"
            units.setdefault(key, []).append(c)

        for members in units.values():
            if any(c.name in self.starting for c in members):
                continue
            times = [self.last_request[c.name] for c in members if c.name in self.last_request]
            if not times:
                continue
            last = max(times)
            delay = min(parse_duration(c.labels.get("autostart.stop-delay")) for c in members)
            if now - last < timedelta(seconds=delay):
                continue

            running = [c for c in members if c.status == "running"]
            if not running:
                continue

            for c in running:
                try:
                    await self.docker.stop(c.name)
                except Exception as exc:
                    log.warning("failed to auto-stop %s: %s", c.name, exc)
                    continue
                self.last_request.pop(c.name, None)
                log.info("auto-stopped %s due to inactivity", c.name)
                updated = None
                try:
                    updated = await self.docker.inspect(c.name)
                except Exception:
                    pass
                label = c.stop_delay
                await self.broadcast(
                    {
                        "type": "auto_stop",
                        "container": c.name,
                        "message": (
                            f"Stopped due to inactivity ({label} timeout)"
                            if label != "not set"
                            else "Stopped due to inactivity"
                        ),
                        "state": self.view(updated) if updated else None,
                    }
                )

    async def stop_all_managed(self) -> None:
        """Stop every running managed container (used when STOP_ON_STARTUP=true)."""
        managed = await self.docker.list_managed()
        running = [c for c in managed if c.status == "running"]
        if not running:
            log.info("startup: no managed containers were running")
            return
        for c in running:
            try:
                await self.docker.stop(c.name)
                log.info("startup: stopped %s", c.name)
            except Exception as exc:
                log.warning("startup: failed to stop %s: %s", c.name, exc)

    async def inactivity_loop(self) -> None:
        while True:
            try:
                await self.check_inactivity()
            except Exception:
                log.exception("inactivity check failed")
            await asyncio.sleep(INACTIVITY_INTERVAL)

    async def sync_loop(self) -> None:
        while True:
            await asyncio.sleep(SYNC_INTERVAL)
            if not self.subscribers:
                continue
            try:
                await self.broadcast({"type": "sync", "containers": await self.list_views()})
            except Exception as exc:
                log.warning("periodic container sync failed: %s", exc)


# ─── FastAPI app ─────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI):
    controller: Controller = app.state.controller
    try:
        await controller.adopt_running_containers()
    except Exception:
        log.exception("startup: failed to adopt already-running containers")
    tasks = [
        asyncio.create_task(controller.inactivity_loop()),
        asyncio.create_task(controller.sync_loop()),
    ]
    if controller.settings.stop_on_startup:
        tasks.append(asyncio.create_task(controller.stop_all_managed()))
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        activation_tasks = list(controller.tasks.values())
        for task in activation_tasks:
            task.cancel()
        if activation_tasks:
            await asyncio.gather(*activation_tasks, return_exceptions=True)
        await controller.docker.aclose()
        await controller.traefik.aclose()


async def require_token(request: Request) -> None:
    """Enforce CONTROLLER_TOKEN on state-changing endpoints when configured."""
    expected = request.app.state.controller.settings.token
    if not expected:
        return
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        token = header[7:].strip()
    else:
        token = request.headers.get("x-controller-token", "")
    if not hmac.compare_digest(token, expected):
        raise HTTPException(
            status_code=401,
            detail="Unauthorized",
            headers={"WWW-Authenticate": "Bearer"},
        )


def create_app(
    settings: Settings | None = None,
    docker: Any | None = None,
    traefik: Any | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    docker = docker or DockerClient(settings.docker_socket)
    traefik = traefik or TraefikClient(settings.traefik_url)
    controller = Controller(docker, traefik, settings)

    app = FastAPI(title="Traefik Autostart Controller", lifespan=lifespan)
    app.state.controller = controller

    @app.post("/wake")
    async def wake(request: Request, _: None = Depends(require_token)):
        try:
            body = await request.json()
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid JSON")
        host = body.get("host") if isinstance(body, dict) else None
        if not isinstance(host, str) or not host.strip():
            raise HTTPException(status_code=400, detail="Missing host")
        status, payload = await controller.wake(host.strip())
        return JSONResponse(status_code=status, content=payload)

    @app.get("/containers")
    async def list_containers():
        return await controller.list_views()

    @app.get("/containers/{name}")
    async def get_container(name: str):
        return controller.view(await controller.require_managed(name))

    @app.post("/containers/{name}/start")
    async def start_container(name: str, _: None = Depends(require_token)):
        await controller.manual_start(name)
        return {"status": "ok"}

    @app.post("/containers/{name}/stop")
    async def stop_container(name: str, _: None = Depends(require_token)):
        await controller.manual_stop(name)
        return {"status": "ok"}

    @app.post("/groups/{name}/stop")
    async def stop_group(name: str, _: None = Depends(require_token)):
        stopped = await controller.stop_group(name)
        return {"status": "ok", "stopped": stopped}

    @app.get("/events/history")
    async def get_events_history():
        return list(controller.history)

    @app.get("/events")
    async def events():
        return EventSourceResponse(controller.event_generator())

    @app.get("/debug/traefik-test")
    async def traefik_test():
        """Test connectivity to the Traefik API."""
        try:
            data = await controller.traefik.rawdata()
        except Exception as exc:
            return {
                "status": "error",
                "traefik_url": settings.traefik_url,
                "error": str(exc),
            }
        routers = list((data.get("routers") or {}).keys())
        services = list((data.get("services") or {}).keys())
        return {
            "status": "ok",
            "traefik_url": settings.traefik_url,
            "routers_count": len(routers),
            "services_count": len(services),
            "sample_routers": routers[:5],
            "sample_services": services[:5],
        }

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/version")
    async def version():
        return {
            "version": APP_VERSION,
            "revision": APP_REVISION,
            "created": APP_CREATED,
            "source": APP_SOURCE,
        }

    @app.get("/", response_class=HTMLResponse)
    async def index():
        return controller.index_html()

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=5000)
