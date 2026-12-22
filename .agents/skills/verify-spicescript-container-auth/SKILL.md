---
name: verify-spicescript-container-auth
description: Prove, with a real `testoperator script` run against a built `spiced`, how the spicescript runner lets a host-network source container (Debezium Server's HTTP sink) reach `spiced`, under both Docker daemon modes, with authentication off and on. Covers the `host.docker.internal:<port>` entry the served spicepod gets for the HTTP `Host` policy, the instance key (`${instance.api_key}`) the runner requires on a listener it binds beyond loopback, and the relay in the Debezium scripts that sends that key. Use when changing `tools/spicescript/src/runner/container_host.rs`, `ProbeAddresses`, `default_api_key`/`runner_configures_auth` in `tools/spicescript/src/runner/mod.rs`, the Debezium scripts (`debezium-direct`, `debezium-offset-recovery`, `feed-chaos`), or the `spiced` HTTP `Host` policy or no-credential listener rules.
---

# Verify spicescript container reachability and auth

Unit tests in `tools/spicescript` (`container_host::tests`, `runner::tests::default_api_key*`) check the spicepod the runner serves. They do not prove that a container actually reaches `spiced`, or that `spiced` enforces the key. This skill does, end to end. Record the commit SHA of `testoperator` and of `spiced` beside every output you paste.

## What each mode exercises

| Docker daemon | `${instance.host_from_container}` | `spiced` HTTP listener | Runner-configured auth | What the served spicepod gets |
|---|---|---|---|---|
| rootful | `host.docker.internal` | loopback | none | `host.docker.internal:<http_port>` in `runtime.allowed_hosts` (started, or joined to the script's list) |
| rootless | this machine's routable IP | `0.0.0.0` | `${instance.api_key}:rw` as the only key, when the spicepod has no `runtime.auth` | nothing for the host list: the IP is answered anyway |

With authentication on and no host list, `spiced` answers any `Host`, so the runner adds no list there; with a host list, the entry joins it whether or not auth is on (`container_host::ContainerHost::allow`).

## Build

```bash
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-target}
cargo build -p spiced -p testoperator
```

An unoptimized `spiced` needs a larger thread stack for the CDC apply thread: run every script below with `RUST_MIN_STACK=67108864`.

## Docker daemons

Both modes need Docker on Linux. A rootful daemon is the default `docker`. For a rootless one on the same machine (needs `rootlesskit`, `slirp4netns`, `uidmap` and a subuid range):

```bash
export XDG_RUNTIME_DIR=/tmp/xdg-$(id -u); mkdir -p "$XDG_RUNTIME_DIR"; chmod 700 "$XDG_RUNTIME_DIR"
PATH=/usr/sbin:/usr/share/docker.io/contrib:$PATH nohup dockerd-rootless.sh --data-root /var/tmp/docker-rootless-$USER >/tmp/dockerd-rootless.log 2>&1 &
export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/docker.sock   # only for the rootless runs
docker info --format '{{.SecurityOptions}}'               # must list name=rootless
```

## Loop

Run each script on both daemons. `T` is the built `testoperator`, `S` the built `spiced`.

```bash
RUST_MIN_STACK=67108864 $T script --work-dir /tmp/ss-rootful --spiced head=$S test/spicescript/debezium-direct.yaml
RUST_MIN_STACK=67108864 DOCKER_HOST=unix://$XDG_RUNTIME_DIR/docker.sock \
  $T script --work-dir /tmp/ss-rootless --spiced head=$S test/spicescript/debezium-direct.yaml
```

Then `debezium-offset-recovery.yaml` and `feed-chaos.yaml --matrix src=postgres` the same way.

Read back, per instance, from `<work-dir>/<instance>/`:

- the served `spicepod.yaml`: rootful has `host.docker.internal:<port>` under `runtime.allowed_hosts`; rootless has `runtime.auth.api-key.keys: [spicescript-…:rw]`.
- `spiced.log`: the listener line. Rootful: `Spice Runtime HTTP on 127.0.0.1:<port> serves requests without credentials as the local operator`. Rootless: `Enabled API key authentication on HTTP routes` then `Spice Runtime HTTP listening on 0.0.0.0:<port>`, and no `serves requests without credentials read-only` warning.
- Background steps (`no-duplicates` in `debezium-offset-recovery` and `feed-chaos`) must report successful iterations on the rootless daemon too. `background 'no-duplicates' had no successful iteration: all N failed with allowed errors` there means the background client sent no key (401s hidden by the `^[45][0-9][0-9] ` allow-list).

### Auth on, rootful

The rootful daemon runs `spiced` without auth unless the script configures it. To prove the sink sends the key there too, copy the script **outside the repository** and add to its `spicepod:`

```yaml
runtime:
  auth:
    api-key:
      enabled: true
      keys: ['${instance.api_key}:rw']
```

It must pass. Add `allowed_hosts: [spice.example.internal]` beside `auth` and run again: the served spicepod's list must carry `host.docker.internal:<port>` too, and the run must pass (the entry joins a list even with auth on). Finally change the relay's key argument to a wrong value: the CDC checks must fail, and Debezium Server's log (`docker logs <dbz container>` with `--keep`) shows `Failed to publish event: Unauthorized`, which proves the key is checked, not ignored.

### Wide listener, with and without a key

`spiced` stops when a run ends (`--keep` keeps only the source containers), so start one yourself on `0.0.0.0` with the spicepod a rootless run served (`<work-dir>/<instance>/spicepod.yaml`, whose `runtime.auth` holds the instance key), and one without `runtime.auth`:

```bash
curl -s -w ' %{http_code}\n' -X POST "http://$ROUTABLE_IP:$PORT/v1/sql" -d 'SELECT 1'                       # Unauthorized 401: the runner's key is required
curl -s -w ' %{http_code}\n' -X POST -H "X-API-Key: $KEY" "http://$ROUTABLE_IP:$PORT/v1/sql" -d 'SELECT 1'  # [{"Int64(1)":1}] 200
```

`test/spicescript/anonymous-access.yaml` covers the `spiced` side of a wide listener without `runtime.auth` (its `every-interface` variant: read-only, writes refused) and with it.

## Not proof

- A unit test or `cargo check` of `tools/spicescript`.
- A rootful run alone: it never binds beyond loopback, so it never exercises the runner-configured key.
- Keep one-off script copies and curl harnesses out of the repository.
