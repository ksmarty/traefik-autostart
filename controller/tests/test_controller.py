"""Tests for the Traefik Autostart controller."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

import main
from main import (
    Container,
    Controller,
    DockerClient,
    DockerError,
    Settings,
    create_app,
    is_managed,
    parse_duration,
    rule_hosts,
)


def make_container(
    name: str,
    status: str = "exited",
    *,
    group: str | None = None,
    stop_delay: str | None = None,
    labels: dict[str, str] | None = None,
    started_at: datetime | None = None,
) -> Container:
    lbl = dict(labels or {})
    lbl["autostart.enable"] = "true"
    if group is not None:
        lbl["autostart.group"] = group
    if stop_delay is not None:
        lbl["autostart.stop-delay"] = stop_delay
    health = "healthy" if status == "running" else status
    return Container(
        name=name,
        id=(name + "0" * 12)[:12],
        status=status,
        health=health,
        labels=lbl,
        started_at=started_at,
    )


class FakeDocker:
    def __init__(self, containers: list[Container] | None = None):
        self.containers = {c.name: c for c in containers or []}
        self.started: list[str] = []
        self.stopped: list[str] = []
        self.fail_start: set[str] = set()
        self.closed = False

    async def aclose(self) -> None:
        self.closed = True

    def _set(self, name: str, **changes) -> None:
        self.containers[name] = dataclasses.replace(self.containers[name], **changes)

    async def inspect(self, name: str) -> Container | None:
        return self.containers.get(name)

    async def list_managed(self) -> list[Container]:
        return [c for c in self.containers.values() if is_managed(c.labels)]

    async def start(self, name: str) -> None:
        self.started.append(name)
        if name in self.fail_start:
            raise DockerError(f"failed to start {name}")
        self._set(name, status="running", health="healthy", started_at=main._utcnow())

    async def stop(self, name: str) -> None:
        self.stopped.append(name)
        self._set(name, status="exited", health="exited")


class FakeTraefik:
    def __init__(self, data: dict | None = None):
        self.data = data or {"routers": {}, "services": {}}
        self.fail: Exception | None = None
        self.closed = False

    async def aclose(self) -> None:
        self.closed = True

    async def rawdata(self) -> dict:
        if self.fail:
            raise self.fail
        return self.data


UP_RAWDATA = {
    "routers": {
        "app@docker": {"rule": "Host(`app.local`)", "service": "app@docker"},
        "db@docker": {"rule": "Host(`db.local`)", "service": "db@docker"},
    },
    "services": {
        "app@docker": {"loadBalancer": {"servers": [{"status": "UP"}]}},
        "db@docker": {"loadBalancer": {"servers": [{"status": "UP"}]}},
    },
}


def make_controller(containers, *, settings=None, traefik=None):
    docker = FakeDocker(containers)
    traefik = traefik or FakeTraefik(UP_RAWDATA)
    settings = settings or Settings()
    return Controller(docker, traefik, settings), docker, traefik


def wait_for(predicate, timeout: float = 3.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


# ─── pure helpers ────────────────────────────────────────────────────────────


def test_rule_hosts():
    assert rule_hosts("Host(`Example.COM`) && PathPrefix(`/`)") == {"example.com"}
    assert rule_hosts("Host(`a.test`, `b.test`)") == {"a.test", "b.test"}
    assert rule_hosts('Host("quoted.test")') == {"quoted.test"}
    assert rule_hosts("HostRegexp(`.+\\.test`)") == set()
    assert rule_hosts("") == set()


@pytest.mark.parametrize(
    ("raw", "seconds"),
    [
        ("30", 30.0),
        ("30s", 30.0),
        ("5m", 300.0),
        ("2h", 7200.0),
        ("1d", 86400.0),
        (" 1.5m ", 90.0),
    ],
)
def test_parse_duration_valid(raw, seconds):
    assert parse_duration(raw) == seconds


@pytest.mark.parametrize("raw", [None, "", "soon", "-5m", "1w", "0s"])
def test_parse_duration_invalid_uses_default(raw):
    assert parse_duration(raw, default=42.0) == 42.0


# ─── Docker client ───────────────────────────────────────────────────────────


def _docker_client(handler) -> DockerClient:
    return DockerClient("/nonexistent.sock", transport=httpx.MockTransport(handler))


def test_docker_inspect_parses_health_and_labels():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/containers/app/json"
        return httpx.Response(
            200,
            json={
                "Id": "abcdef0123456789",
                "Name": "/app",
                "State": {
                    "Status": "running",
                    "Health": {"Status": "starting"},
                    "StartedAt": "2026-12-20T10:00:00.123456789Z",
                },
                "Config": {"Labels": {"autostart.enable": "true", "autostart.group": "g"}},
            },
        )

    async def run():
        client = _docker_client(handler)
        try:
            c = await client.inspect("app")
        finally:
            await client.aclose()
        assert c is not None
        assert c.name == "app"
        assert c.short_id == "abcdef012345"
        assert c.status == "running"
        assert c.health == "starting"
        assert c.group == "g"
        assert c.stop_delay == "not set"
        assert c.started_at == datetime(2026, 12, 20, 10, 0, 0, 123456, tzinfo=timezone.utc)

    asyncio.run(run())


def test_docker_inspect_not_found_returns_none():
    async def run():
        client = _docker_client(lambda request: httpx.Response(404))
        try:
            assert await client.inspect("missing") is None
        finally:
            await client.aclose()

    asyncio.run(run())


def test_docker_list_managed_filters_and_inspects():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/containers/json":
            assert request.url.params.get("all") == "1"
            return httpx.Response(
                200,
                json=[
                    {"Names": ["/app"], "Labels": {"autostart.enable": "true"}},
                    {"Names": ["/plain"], "Labels": {}},
                    {"Names": ["/grouped"], "Labels": {"autostart.group": "g"}},
                ],
            )
        name = request.url.path.split("/")[2]
        return httpx.Response(
            200,
            json={
                "Id": name * 4,
                "Name": "/" + name,
                "State": {"Status": "exited"},
                "Config": {"Labels": {"autostart.enable": "true"}},
            },
        )

    async def run():
        client = _docker_client(handler)
        try:
            containers = await client.list_managed()
        finally:
            await client.aclose()
        assert sorted(c.name for c in containers) == ["app", "grouped"]

    asyncio.run(run())


def test_docker_start_and_stop():
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "POST" and request.url.path.endswith("/stop"):
            assert request.url.params.get("t") == str(main.DOCKER_STOP_TIMEOUT)
        return httpx.Response(204)

    async def run():
        client = _docker_client(handler)
        try:
            await client.start("app")
            await client.stop("app")
        finally:
            await client.aclose()

    asyncio.run(run())
    assert calls == [
        ("POST", "/containers/app/start"),
        ("POST", "/containers/app/stop"),
    ]


def test_docker_start_failure_raises():
    async def run():
        client = _docker_client(lambda request: httpx.Response(500, text="boom"))
        try:
            with pytest.raises(DockerError):
                await client.start("app")
        finally:
            await client.aclose()

    asyncio.run(run())


# ─── Controller: wake flow ───────────────────────────────────────────────────


def test_wake_starts_stopped_container_and_becomes_ready():
    async def run():
        controller, docker, _ = make_controller([make_container("app", "exited")])

        status, body = await controller.wake("app.local")
        assert status == 202
        assert body["status"] == "starting"
        assert body["container"] == "app"

        await asyncio.gather(*list(controller.tasks.values()))

        status, body = await controller.wake("app.local")
        assert status == 200
        assert body == {"status": "ok", "container": "app", "group": []}
        assert docker.started == ["app"]

    asyncio.run(run())


def test_wake_running_container_returns_ready_immediately():
    async def run():
        controller, docker, _ = make_controller([make_container("app", "running")])
        status, body = await controller.wake("app.local")
        assert status == 200
        assert docker.started == []

    asyncio.run(run())


def test_wake_unknown_host_404():
    async def run():
        controller, _, _ = make_controller([make_container("app", "running")])
        with pytest.raises(main.HTTPException) as exc:
            await controller.wake("nope.local")
        assert exc.value.status_code == 404

    asyncio.run(run())


def test_wake_group_starts_all_members():
    async def run():
        containers = [
            make_container("app", "exited", group="stack"),
            make_container("db", "exited", group="stack"),
            make_container("other", "exited"),
        ]
        controller, docker, _ = make_controller(containers)

        status, body = await controller.wake("app.local")
        assert status == 202
        assert body["group_name"] == "stack"
        assert {m["name"]: m["status"] for m in body["group"]} == {
            "app": "starting",
            "db": "starting",
        }

        await asyncio.gather(*list(controller.tasks.values()))
        assert sorted(docker.started) == ["app", "db"]

        status, body = await controller.wake("app.local")
        assert status == 200
        assert body["group"] == [
            {"name": "app", "status": "ready"},
            {"name": "db", "status": "ready"},
        ]

    asyncio.run(run())


def test_wake_group_with_running_target_starts_missing_sibling():
    """A running target must not block forever when a sibling is stopped."""

    async def run():
        containers = [
            make_container("app", "running", group="stack"),
            make_container("db", "exited", group="stack"),
        ]
        controller, docker, _ = make_controller(containers)

        status, body = await controller.wake("app.local")
        assert status == 202
        assert {m["name"]: m["status"] for m in body["group"]} == {
            "app": "ready",
            "db": "starting",
        }

        await asyncio.gather(*list(controller.tasks.values()))
        assert docker.started == ["db"]

        status, body = await controller.wake("app.local")
        assert status == 200
        assert all(m["status"] == "ready" for m in body["group"])

    asyncio.run(run())


def test_wake_deduplicates_concurrent_activation():
    async def run():
        controller, docker, _ = make_controller([make_container("app", "exited")])
        results = await asyncio.gather(
            controller.wake("app.local"),
            controller.wake("app.local"),
            controller.wake("app.local"),
        )
        assert all(status == 202 for status, _ in results)
        assert len(controller.tasks) == 1
        await asyncio.gather(*list(controller.tasks.values()))
        assert docker.started == ["app"]

    asyncio.run(run())


def test_wake_group_activity_is_recorded_for_every_member():
    async def run():
        containers = [
            make_container("app", "running", group="stack"),
            make_container("db", "running", group="stack"),
        ]
        controller, _, _ = make_controller(containers)
        await controller.wake("app.local")
        assert set(controller.last_request) == {"app", "db"}

    asyncio.run(run())


def test_wake_broadcasts_events_to_subscribers():
    async def run():
        controller, _, _ = make_controller([make_container("app", "exited")])
        queue: asyncio.Queue = asyncio.Queue()
        controller.subscribers.add(queue)

        await controller.wake("app.local")
        await asyncio.gather(*list(controller.tasks.values()))

        events = []
        while not queue.empty():
            events.append(queue.get_nowait())
        types = [e["type"] for e in events]
        assert "starting" in types
        assert "ready" in types
        assert events[-1]["state"]["status"] == "running"

    asyncio.run(run())


def test_wake_failed_start_broadcasts_error_and_can_retry():
    async def run():
        controller, docker, _ = make_controller([make_container("app", "exited")])
        docker.fail_start.add("app")
        queue: asyncio.Queue = asyncio.Queue()
        controller.subscribers.add(queue)

        await controller.wake("app.local")
        await asyncio.gather(*list(controller.tasks.values()))
        assert "app" not in controller.starting
        assert controller.tasks == {}
        events = [queue.get_nowait() for _ in range(queue.qsize())]
        event_types = [e["type"] for e in events]
        assert "error" in event_types
        error = next(e for e in events if e["type"] == "error")
        assert "failed to start app" in error["message"]

        docker.fail_start.clear()
        status, _ = await controller.wake("app.local")
        assert status == 202
        await asyncio.gather(*list(controller.tasks.values()))
        status, _ = await controller.wake("app.local")
        assert status == 200

    asyncio.run(run())


def test_wake_reports_verbose_progress_messages():
    async def run():
        containers = [
            make_container("app", "exited", group="stack"),
            make_container("db", "exited", group="stack"),
        ]
        controller, docker, _ = make_controller(containers)
        queue: asyncio.Queue = asyncio.Queue()
        controller.subscribers.add(queue)

        gate = asyncio.Event()
        original_start = docker.start

        async def slow_start(name: str) -> None:
            await gate.wait()
            await original_start(name)

        docker.start = slow_start

        status, body = await controller.wake("app.local")
        assert status == 202
        assert body["phase"] in {"queued", "starting"}
        assert body["message"]

        await asyncio.sleep(0.02)
        status, body = await controller.wake("app.local")
        assert status == 202
        assert body["phase"] == "starting"
        assert body["message"] == "Requesting Docker start for app\u2026"
        members = {m["name"]: m for m in body["group"]}
        assert members["app"]["phase"] == "starting"
        assert members["app"]["message"] == "Requesting Docker start for app\u2026"
        assert members["app"]["health"] == "exited"

        gate.set()
        await asyncio.gather(*list(controller.tasks.values()))

        events = []
        while not queue.empty():
            events.append(queue.get_nowait())
        progress = [e for e in events if e["type"] == "progress"]
        assert any(e["phase"] == "starting" and "Requesting Docker start" in e["message"] for e in progress)
        assert any(e["type"] == "ready" for e in events)

    asyncio.run(run())


def test_health_poll_reports_status_and_health_transitions():
    async def run():
        controller, docker, _ = make_controller([make_container("app", "exited")])
        queue: asyncio.Queue = asyncio.Queue()
        controller.subscribers.add(queue)

        states = iter([
            ("created", "created"),
            ("running", "starting"),
            ("running", "starting"),
            ("running", "healthy"),
            ("running", "healthy"),
        ])

        async def staged_inspect(name: str):
            status, health = next(states)
            return dataclasses.replace(docker.containers[name], status=status, health=health)

        docker.inspect = staged_inspect
        old_interval = main.HEALTH_POLL_INTERVAL
        main.HEALTH_POLL_INTERVAL = 0.001
        try:
            assert await controller._track_health("app") is True
        finally:
            main.HEALTH_POLL_INTERVAL = old_interval

        events = []
        while not queue.empty():
            events.append(queue.get_nowait())
        messages = [e["message"] for e in events if e["type"] == "progress"]
        assert any("waiting for it to run" in m for m in messages)
        assert any("waiting for its health check" in m for m in messages)
        assert any("is running (health: healthy)" in m for m in messages)

    asyncio.run(run())


def test_wait_for_traefik_backend_reports_server_statuses():
    async def run():
        controller, _, traefik = make_controller([make_container("app", "running")])
        down = {
            "routers": {"app@docker": {"rule": "Host(`app.local`)", "service": "app@docker"}},
            "services": {"app@docker": {"loadBalancer": {"servers": [{"status": "DOWN"}]}}},
        }
        up = {
            "routers": {"app@docker": {"rule": "Host(`app.local`)", "service": "app@docker"}},
            "services": {"app@docker": {"loadBalancer": {"servers": [{"status": "UP"}]}}},
        }
        responses = iter([down, down, up])

        async def rawdata():
            return next(responses)

        traefik.rawdata = rawdata
        seen: list[dict] = []

        async def report(info: dict) -> None:
            seen.append(dict(info))

        old_interval = main.TRAEFIK_WAIT_INTERVAL
        main.TRAEFIK_WAIT_INTERVAL = 0.001
        try:
            assert await controller.wait_for_traefik_backend("app.local", on_poll=report) is True
        finally:
            main.TRAEFIK_WAIT_INTERVAL = old_interval

        assert len(seen) >= 3
        assert seen[0]["router_found"] is True
        assert seen[0]["server_statuses"] == ["DOWN"]
        assert seen[-1]["server_statuses"] == ["UP"]

    asyncio.run(run())


def test_find_by_host_matches_router_labels_case_insensitively():
    async def run():
        c = make_container(
            "app",
            "running",
            labels={
                "traefik.http.routers.app.rule": "Host(`App.Local`) && PathPrefix(`/`)"
            },
        )
        controller, _, _ = make_controller([c])
        found, _ = await controller.find_container_by_host("app.local")
        assert found is not None and found.name == "app"

    asyncio.run(run())


def test_find_by_host_falls_back_to_traefik_router_service():
    async def run():
        c = make_container(
            "myapp",
            "running",
            labels={"traefik.http.services.web.loadbalancer.server.port": "80"},
        )
        traefik = FakeTraefik(
            {
                "routers": {
                    "web@docker": {
                        "rule": "Host(`web.local`)",
                        "service": "web@docker",
                    }
                },
                "services": {},
            }
        )
        controller, _, _ = make_controller([c], traefik=traefik)
        found, _ = await controller.find_container_by_host("web.local")
        assert found is not None and found.name == "myapp"

    asyncio.run(run())


# ─── Controller: inactivity ──────────────────────────────────────────────────


def test_inactivity_stops_idle_group_and_clears_timers():
    async def run():
        containers = [
            make_container("app", "running", group="stack", stop_delay="5m"),
            make_container("db", "running", group="stack", stop_delay="5m"),
        ]
        controller, docker, _ = make_controller(containers)
        old = main._utcnow() - timedelta(minutes=6)
        controller.last_request = {"app": old, "db": old}
        queue: asyncio.Queue = asyncio.Queue()
        controller.subscribers.add(queue)

        await controller.check_inactivity()

        assert sorted(docker.stopped) == ["app", "db"]
        assert controller.last_request == {}
        event_types = [queue.get_nowait()["type"] for _ in range(queue.qsize())]
        assert event_types.count("auto_stop") == 2

    asyncio.run(run())


def test_inactivity_uses_most_recent_group_request():
    async def run():
        containers = [
            make_container("app", "running", group="stack", stop_delay="5m"),
            make_container("db", "running", group="stack", stop_delay="5m"),
        ]
        controller, docker, _ = make_controller(containers)
        controller.last_request = {
            "app": main._utcnow() - timedelta(minutes=10),
            "db": main._utcnow(),
        }

        await controller.check_inactivity()
        assert docker.stopped == []

    asyncio.run(run())


def test_inactivity_skips_recent_and_starting_containers():
    async def run():
        containers = [
            make_container("recent", "running", stop_delay="5m"),
            make_container("busy", "running", stop_delay="5m"),
        ]
        controller, docker, _ = make_controller(containers)
        controller.last_request = {
            "recent": main._utcnow(),
            "busy": main._utcnow() - timedelta(hours=1),
        }
        controller.starting.add("busy")

        await controller.check_inactivity()
        assert docker.stopped == []

    asyncio.run(run())


def test_inactivity_adopts_untracked_running_container():
    """A container without a timer is adopted, then stopped after stop-delay."""
    async def run():
        controller, docker, _ = make_controller(
            [make_container("app", "running", stop_delay="1s")]
        )
        await controller.check_inactivity()
        assert docker.stopped == []
        assert "app" in controller.last_request

        controller.last_request["app"] = main._utcnow() - timedelta(seconds=2)
        await controller.check_inactivity()
        assert docker.stopped == ["app"]

    asyncio.run(run())


def test_adopt_running_uses_docker_started_at_so_idle_containers_stop_after_restart():
    async def run():
        started = main._utcnow() - timedelta(minutes=20)
        containers = [
            make_container("app", "running", stop_delay="10m", started_at=started),
            make_container("db", "running", group="stack", stop_delay="10m", started_at=started),
        ]
        controller, docker, _ = make_controller(containers)

        # Simulates a freshly recreated controller with empty in-memory timers.
        await controller.adopt_running_containers()
        assert controller.last_request["app"] == started
        assert controller.last_request["db"] == started

        await controller.check_inactivity()
        assert sorted(docker.stopped) == ["app", "db"]

    asyncio.run(run())


def test_adopt_running_falls_back_to_now_when_started_at_missing():
    async def run():
        controller, _, _ = make_controller([make_container("app", "running", stop_delay="10m")])
        before = main._utcnow()
        await controller.adopt_running_containers()
        assert controller.last_request["app"] >= before

    asyncio.run(run())


def test_startup_adopts_already_running_containers():
    app, _ = _client([
        make_container(
            "app",
            "running",
            stop_delay="10m",
            started_at=main._utcnow() - timedelta(minutes=1),
        )
    ])
    with TestClient(app):
        controller = app.state.controller
        assert "app" in controller.last_request


# ─── HTTP API ────────────────────────────────────────────────────────────────


def _client(containers, *, settings=None, traefik=None):
    settings = settings or Settings()
    traefik = traefik or FakeTraefik(UP_RAWDATA)
    docker = FakeDocker(containers)
    app = create_app(settings=settings, docker=docker, traefik=traefik)
    return app, docker


def test_api_wake_and_containers_flow():
    app, docker = _client([make_container("app", "exited")])
    with TestClient(app) as client:
        r = client.post("/wake", json={"host": "app.local"})
        assert r.status_code == 202
        assert r.json()["status"] == "starting"

        assert wait_for(
            lambda: client.get("/containers/app").json()["status"] == "running"
        )
        r = client.post("/wake", json={"host": "app.local"})
        assert r.status_code == 200

        r = client.get("/containers")
        assert r.status_code == 200
        assert [c["name"] for c in r.json()] == ["app"]

        assert docker.started == ["app"]


def test_api_wake_validation():
    app, _ = _client([make_container("app", "running")])
    with TestClient(app) as client:
        assert client.post("/wake", content=b"not json").status_code == 400
        assert client.post("/wake", json={}).status_code == 400
        assert client.post("/wake", json={"host": ""}).status_code == 400
        assert client.post("/wake", json={"host": "unknown.local"}).status_code == 404


def test_api_token_protects_mutating_endpoints():
    app, docker = _client(
        [make_container("app", "running")], settings=Settings(token="secret")
    )
    with TestClient(app) as client:
        assert client.post("/wake", json={"host": "app.local"}).status_code == 401
        assert client.post("/containers/app/stop").status_code == 401
        assert client.post("/groups/g/stop").status_code == 401

        ok = client.post(
            "/wake",
            json={"host": "app.local"},
            headers={"Authorization": "Bearer secret"},
        )
        assert ok.status_code == 200

        ok = client.post(
            "/containers/app/stop",
            headers={"X-Controller-Token": "secret"},
        )
        assert ok.status_code == 200
        assert docker.stopped == ["app"]

        # Read-only endpoints stay accessible.
        assert client.get("/containers").status_code == 200
        assert client.get("/health").status_code == 200


def test_api_manual_start_stop_and_group_stop():
    app, docker = _client(
        [
            make_container("app", "exited", group="stack"),
            make_container("db", "running", group="stack"),
            make_container("other", "exited"),
        ]
    )
    with TestClient(app) as client:
        assert client.get("/containers/other").status_code == 200

        r = client.post("/containers/app/start")
        assert r.status_code == 200
        assert docker.started == ["app"]

        r = client.post("/containers/not-managed/start")
        assert r.status_code == 404

        r = client.post("/groups/stack/stop")
        assert r.status_code == 200
        assert sorted(r.json()["stopped"]) == ["app", "db"]
        assert sorted(docker.stopped) == ["app", "db"]

        r = client.post("/containers/app/stop")
        assert r.status_code == 200


def test_api_events_history_and_dashboard():
    app, _ = _client([make_container("app", "exited")])
    with TestClient(app) as client:
        r = client.post("/wake", json={"host": "app.local"})
        assert r.status_code == 202
        assert wait_for(lambda: client.get("/containers/app").json()["status"] == "running")

        r = client.get("/events/history")
        assert r.status_code == 200
        history = r.json()
        assert any(e["type"] == "ready" for e in history)
        assert all("timestamp" in e for e in history)

        r = client.get("/")
        assert r.status_code == 200
        assert "Traefik Autostart Controller" in r.text

        r = client.get("/health")
        assert r.json() == {"status": "ok"}


def test_api_version_metadata(monkeypatch):
    monkeypatch.setattr(main, "APP_VERSION", "9.8.7")
    monkeypatch.setattr(main, "APP_REVISION", "abcdef123456")
    monkeypatch.setattr(main, "APP_CREATED", "2026-12-20T00:00:00Z")
    monkeypatch.setattr(main, "APP_SOURCE", "https://example.test/repo")

    app, _ = _client([])
    with TestClient(app) as client:
        r = client.get("/version")
        assert r.status_code == 200
        assert r.json() == {
            "version": "9.8.7",
            "revision": "abcdef123456",
            "created": "2026-12-20T00:00:00Z",
            "source": "https://example.test/repo",
        }


def test_stop_on_startup_is_opt_in():
    container = make_container("app", "running")

    app, docker = _client([container])
    with TestClient(app):
        time.sleep(0.05)
    assert docker.stopped == []

    app, docker = _client([container], settings=Settings(stop_on_startup=True))
    with TestClient(app) as client:
        assert wait_for(lambda: docker.stopped == ["app"])
        # Readiness endpoint remains available immediately.
        r = client.get("/health")
        assert r.status_code == 200


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("TRAEFIK_API_URL", "http://traefik:8080/")
    monkeypatch.setenv("CONTROLLER_TOKEN", "s3cret")
    monkeypatch.setenv("STOP_ON_STARTUP", "true")
    monkeypatch.setenv("START_TIMEOUT", "12.5")
    settings = Settings.from_env()
    assert settings.traefik_url == "http://traefik:8080"
    assert settings.token == "s3cret"
    assert settings.stop_on_startup is True
    assert settings.start_timeout == 12.5


def test_debug_traefik_test():
    async def run():
        controller, _, _ = make_controller([], traefik=FakeTraefik(UP_RAWDATA))
        app = create_app(settings=Settings(), docker=controller.docker, traefik=controller.traefik)
        return app

    app = asyncio.run(run())
    with TestClient(app) as client:
        r = client.get("/debug/traefik-test")
        assert r.status_code == 200
        assert r.json()["routers_count"] == 2
