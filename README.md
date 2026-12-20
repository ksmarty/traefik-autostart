# traefik-autostart

Wake-on-request for Docker containers. Keeps services stopped when idle, starts them automatically when traffic arrives, and stops them again after a configurable inactivity timeout.

**How it works:**
1. A request reaches Traefik; the plugin asks the controller to wake the target container.
2. The controller starts the container (and any group members) and waits until it is healthy and Traefik has registered a healthy backend.
3. The plugin streams a loading page immediately (even while the first controller call is still in flight), shows live startup stages reported by the controller (Docker start, health check, Traefik registration), then reloads once the container is ready.
4. After `autostart.stop-delay` with no requests, the controller stops the container again.

If the controller is recreated, already-running managed containers are adopted automatically using Docker's `StartedAt` timestamp as their last-activity baseline, so they are still stopped once `autostart.stop-delay` has elapsed (no `STOP_ON_STARTUP` needed).

## Requirements

- Traefik v3.6+ (required for `traefik.docker.allownonrunning=true`; older versions drop the router while the container is stopped, so requests 404 before the plugin runs) with experimental plugins enabled
- Docker socket access for the controller
- Traefik API access (for backend readiness checks)

## 1. Configure Traefik

Enable the plugin via static config (current release: `v0.6.0`):

**CLI flags**
```
--experimental.plugins.autostart.modulename=github.com/ksmarty/traefik-autostart
--experimental.plugins.autostart.version=v0.6.0
```

**YAML** (`traefik.yml`)
```yaml
experimental:
  plugins:
    autostart:
      modulename: github.com/ksmarty/traefik-autostart
      version: v0.6.0
```

**TOML** (`traefik.toml`)
```toml
[experimental.plugins.autostart]
  modulename = "github.com/ksmarty/traefik-autostart"
  version = "v0.6.0"
```

For local development, load the plugin from disk instead of the plugin catalog:

```toml
[experimental.localPlugins.autostart]
  moduleName = "github.com/ksmarty/traefik-autostart"
```

The repository includes a ready-to-run local setup in `docker-compose.yml` and `traefik-config/` (`docker compose up -d`).

### Dynamic config (middleware definition)

```yaml
http:
  middlewares:
    autostart:
      plugin:
        autostart:
          timeout: 60                        # max seconds the loading page waits before asking the browser to retry
          url: http://controller:5000/wake   # controller address
          token: change-me                   # optional, required only if CONTROLLER_TOKEN is set
```

## 2. Run the controller

The controller needs access to the Docker socket and the Traefik API.

**docker run**
```bash
docker run -d \
  --name controller \
  --restart unless-stopped \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -e TRAEFIK_API_URL=http://traefik:8080 \
  -p 5000:5000 \
  ghcr.io/ksmarty/traefik-autostart:latest
```

**docker compose**
```yaml
services:
  controller:
    image: ghcr.io/ksmarty/traefik-autostart:latest
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    environment:
      - TRAEFIK_API_URL=http://traefik:8080
      # - CONTROLLER_TOKEN=change-me
    ports:
      - "5000:5000"
```

**Environment variables**

| Variable | Default | Description |
|---|---|---|
| `TRAEFIK_API_URL` | `http://traefik:8080` | Traefik API endpoint |
| `DOCKER_SOCKET` | `/var/run/docker.sock` | Docker socket path |
| `CONTROLLER_TOKEN` | *(empty)* | Optional bearer token required by `POST /wake`, `/containers/{name}/start`, `/containers/{name}/stop`, and `/groups/{name}/stop`. Also accepts `Authorization: Bearer <token>` or `X-Controller-Token`. |
| `STOP_ON_STARTUP` | `false` | If `true`, stop all managed running containers when the controller starts. |
| `START_TIMEOUT` | `60` | Max seconds the controller waits for a container to become healthy and registered in Traefik. |

## 3. Label your containers

Add these labels to any container you want managed:

```yaml
labels:
  - "autostart.enable=true"                                  # opt in to management
  - "traefik.enable=true"
  - "traefik.docker.allownonrunning=true"                    # keep Traefik route alive while stopped
  - "traefik.http.routers.myapp.rule=Host(`myapp.example.com`)"
  - "traefik.http.routers.myapp.middlewares=autostart"
  - "traefik.http.services.myapp.loadbalancer.server.port=80"
```

**Optional labels**

| Label | Default | Description |
|---|---|---|
| `autostart.stop-delay` | `10m` | Idle time before the container is stopped (`30s`, `5m`, `1h`, `1d`) |
| `autostart.group` | — | Start/stop multiple containers as one unit |

Containers without `autostart.enable=true` are visible in the dashboard but are never started or stopped by the controller.

## Full docker-compose example

```yaml
services:
  traefik:
    image: traefik:v3.8
    restart: unless-stopped
    command:
      - --api.insecure=true
      - --providers.docker=true
      - --providers.docker.exposedbydefault=false
      - --providers.file.directory=/etc/traefik/dynamic
      - --entrypoints.web.address=:80
      - --experimental.plugins.autostart.modulename=github.com/ksmarty/traefik-autostart
      - --experimental.plugins.autostart.version=v0.6.0
    ports:
      - "80:80"
      - "8080:8080"
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - ./traefik-config:/etc/traefik/dynamic:ro

  controller:
    image: ghcr.io/ksmarty/traefik-autostart:latest
    restart: unless-stopped
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock
    environment:
      - TRAEFIK_API_URL=http://traefik:8080
    ports:
      - "5000:5000"
    depends_on:
      - traefik

  myapp:
    image: nginx:alpine
    labels:
      - "autostart.enable=true"
      - "autostart.stop-delay=10m"
      - "traefik.enable=true"
      - "traefik.docker.allownonrunning=true"
      - "traefik.http.routers.myapp.rule=Host(`myapp.example.com`)"
      - "traefik.http.routers.myapp.middlewares=autostart"
      - "traefik.http.services.myapp.loadbalancer.server.port=80"
```

`traefik-config/dynamic.yaml`:
```yaml
http:
  middlewares:
    autostart:
      plugin:
        autostart:
          timeout: 60
          url: http://controller:5000/wake
```

## Grouping containers

Containers with the same `autostart.group` start and stop together. A request to the hostname of any member wakes every stopped member. The group is considered active while any member receives traffic; once `stop-delay` has elapsed since the most recent request to any member (using the shortest `stop-delay` in the group), all members are stopped.

```yaml
labels:
  - "autostart.enable=true"
  - "autostart.group=mystack"
  - "autostart.stop-delay=5m"
```

## Controller dashboard

The controller exposes a web dashboard at `http://controller:5000/` showing live container status, current startup stage messages, last request times, and manual start/stop controls. State updates are pushed over SSE at `/events`; recent events are available at `/events/history`. If `CONTROLLER_TOKEN` is set, the dashboard prompts for it when you trigger a manual action.

## Versions and image metadata

Published controller images carry the standard OpenContainers labels:
`org.opencontainers.image.version`, `org.opencontainers.image.revision`, `org.opencontainers.image.created`, and `org.opencontainers.image.source`. Images built from `main` are also tagged with the version from `VERSION` in addition to `latest`, `main`, and the commit SHA.

Check the running controller version:
```bash
curl -s http://localhost:5000/version
docker inspect --format '{{index .Config.Labels "org.opencontainers.image.version"}}' ghcr.io/ksmarty/traefik-autostart:latest
```

Check which plugin version Traefik has loaded:
```bash
curl -sI http://myapp.example.com/ | grep -i x-traefik-autostart-version
```

The local `docker-compose.yml` bind-mounts the plugin source into Traefik. Traefik loads that source when it starts, so after pulling or editing the plugin code, recreate Traefik (`docker compose up -d --force-recreate traefik`) — restarting only the controller leaves the old plugin loaded in Traefik.

## Development

```bash
# Go plugin tests
go test ./...

# Controller tests
python -m venv .venv
.venv/bin/pip install -r controller/requirements-dev.txt
cd controller && ../.venv/bin/pytest -q
```

## Troubleshooting

**Plugin not loading**
- Confirm you're using Traefik v3.6+ with experimental plugins enabled
- Check Traefik logs for plugin errors

**Loading page never appears / Traefik returns 404 while the container is stopped**
- Upgrade to Traefik v3.6+ and set `traefik.docker.allownonrunning=true` on the container. Before v3.6, Traefik removes the router when the container stops, so the plugin middleware is never reached.

**Container not found for host**
- Ensure `autostart.enable=true` is set on the container
- Ensure the container has an explicit `traefik.http.routers.*.rule=Host(...)` label
- Check that `TRAEFIK_API_URL` points to the Traefik API port (default `8080`)
- Verify `traefik.docker.allownonrunning=true` is set so the route exists while stopped

**Loading page still looks like the old version / no progress messages**
- The middleware runs inside Traefik. Recreate Traefik after updating the plugin source or image, not just the controller.
- Check the `X-Traefik-Autostart-Version` response header on a routed request to confirm which plugin build is loaded.

**Controller returns 401**
- `CONTROLLER_TOKEN` is set; configure the same `token` in the middleware and restart Traefik

**Container starts but request isn't forwarded**
- The controller returns 200 only after the container is `running` (and `healthy` when a health check is defined) and Traefik reports a healthy backend
- Increase `START_TIMEOUT` (controller) and `timeout` (middleware) if the container takes longer to start
- Check controller logs: `docker logs controller`
