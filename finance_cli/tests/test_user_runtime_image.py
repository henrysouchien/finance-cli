"""Boot ``container_adapter.py`` through the installed library ``LocalProcessRuntimeBackend``.

Done-criterion 4 of ``cutover-p0-runtime-image``: the same adapter the image runs is
started as a child process group by ``agent_gateway.runtime_placement`` (readiness
probe, SIGTERM->SIGKILL stop, generation increment, ``RuntimePlacementStore``).

The library backend hardcodes a ``deploy/user-runtime/user_runtime_boot.py`` command
under a checkout that does not exist here, so it is driven through its public
``python=`` constructor argument with a wrapper script that drops that path and execs
the adapter with the remaining ``--bundle/--port/--host/--app`` arguments.

Real processes: adapter, Litestream, ``cashnerd_desk_sync.py replicate``, web app and
gateway. The tunnel client below plays the edge.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from collections.abc import Mapping
from typing import Any

import pytest

pytest.importorskip("agent_gateway.runtime_placement")
websockets = pytest.importorskip("websockets")

from agent_gateway.runtime_placement import (  # noqa: E402
    APPROVAL_LOCAL_PATH_ENV_NAMES,
    LocalProcessRuntimeBackend,
    RuntimePlacement,
    _personal_credential_env_names,
    runtime_state_environment,
)
from agent_gateway.runtime_tunnel import TunnelEndpoint  # noqa: E402
from hank_model_transport.user_runtime_credentials import (  # noqa: E402
    USER_RUNTIME_CREDENTIALS_FILE_ENV,
    DeskReplica,
    UserRuntimeIdentity,
    load_user_runtime_credentials,
)
from hank_model_transport.providers.credential_pool import scope_admits_operator_seats  # noqa: E402

from infra.user_runtime.cashnerd_desk_sync import (  # noqa: E402
    LocalReplicaStore,
    flush_verify_restore,
    read_replica_manifest,
    read_writer,
)

REPO = Path(__file__).resolve().parents[2]
ADAPTER = REPO / "infra" / "user_runtime" / "agentcore" / "container_adapter.py"
RULES_TEMPLATE = REPO / "finance_cli" / "data" / "rules_template.yaml"
LITESTREAM = os.environ.get("LITESTREAM_BIN") or shutil.which("litestream") or "/opt/homebrew/bin/litestream"

SID = "9901"
USER_KEY = "k-9901"
ACCOUNT_ID = "acct_9901_chk"
BOOT_TIMEOUT_SECONDS = 90

requires_litestream = pytest.mark.skipif(
    not Path(LITESTREAM).is_file() or not os.access(LITESTREAM, os.X_OK),
    reason="litestream binary not available (set LITESTREAM_BIN)",
)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _identity(sid: str = SID, risk_user_id: int | None = None) -> UserRuntimeIdentity:
    return UserRuntimeIdentity(
        key=f"k-{sid}",
        channel="web",
        slug=f"synth-{sid}",
        email=f"synth-{sid}@example.invalid",
        risk_user_id=int(sid) if risk_user_id is None else risk_user_id,
        role="owner",
        capabilities=(),
    )


def _pg_alive(pgid: int) -> bool:
    # Reap an exited leader that is this process's child first: macOS answers EPERM, not ESRCH,
    # for a group left holding only its zombie leader.
    try:
        os.waitpid(pgid, os.WNOHANG)
    except ChildProcessError:
        pass
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    return True


def _wait_pg_gone(pgid: int, timeout: float = 15.0) -> float:
    started = time.monotonic()
    while _pg_alive(pgid):
        if time.monotonic() - started > timeout:
            raise AssertionError(f"process group {pgid} still alive after {timeout}s")
        time.sleep(0.1)
    return time.monotonic() - started


def _http(method: str, url: str, body: bytes | None = None) -> tuple[int, str]:
    request = urllib.request.Request(url, data=body, method=method)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _port_of(placement: RuntimePlacement) -> int:
    return int(placement.url.rsplit(":", 1)[1])


def _log_tail(path: Path, limit: int = 4000) -> str:
    return path.read_text(errors="replace")[-limit:] if path.exists() else f"<{path} missing>"


def _seed_ledger(base: Path) -> Path:
    """Synthetic single-account ledger for ``SID`` (no real data)."""
    from finance_cli.db import connect, initialize_database
    from finance_cli.user_provisioning import provision_user

    user_dir = base / "seed" / "users" / SID
    user_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    provision_user(
        data_root=user_dir.parent,
        user_id=SID,
        template_rules_path=RULES_TEMPLATE,
        ensure_canonical_categories=True,
    )
    initialize_database(user_dir / "finance.db")
    with connect(db_path=user_dir / "finance.db", expected_user_id=SID) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO accounts "
            "(id, institution_name, account_name, account_type, balance_current_cents, is_active) "
            "VALUES (?, 'Synthetic Bank', 'Synth Checking', 'checking', 12345, 1)",
            (ACCOUNT_ID,),
        )
        conn.commit()
    return user_dir


class OwnLedgerLocalProcessRuntimeBackend(LocalProcessRuntimeBackend):
    """The library's local placement, with the runtime keeping its own approval ledger.

    ai-agent-gateway 0.32's `LocalProcessRuntimeBackend._environment` requires
    `HANK_APPROVALS_EGRESS_URL` and sets `HANK_APPROVAL_TRANSPORT=local`, routing a placed
    runtime's approvals to the edge. CashNerd's placed runtimes keep their own ledger, as
    under 0.29.1 (`user_runtime_boot` points the children at `GATEWAY_APPROVAL_DB_PATH` and
    hands them no bundle), so this environment is the library's minus that transport, the
    way `CashNerdAgentCoreBackend._environment` projects the AgentCore one.
    """

    def _environment(self, user_data_dir: Path, storage_id: str) -> dict[str, str]:
        environ = dict(self._extra_env)
        for name in (
            *APPROVAL_LOCAL_PATH_ENV_NAMES,
            "AGENT_API_USER_CLAIM_HMAC_KEY", "GATEWAY_USER_KEYS", "GATEWAY_API_KEY_WEB",
        ):
            environ.pop(name, None)
        if not scope_admits_operator_seats(storage_id, environ=self._extra_env):
            for name in _personal_credential_env_names():
                environ.pop(name, None)
        environ["USER_DATA_DIR"] = str(user_data_dir)
        environ["MEMORY_STARTUP_USER_ID"] = storage_id
        environ.update(runtime_state_environment(user_data_dir, storage_id))
        return environ

    def _run_restore(self, command: list[str], environ: Mapping[str, str]) -> subprocess.CompletedProcess[str]:
        # 0.32's library runs `deploy/user-runtime/desk_sync.py restore` before every start (0.29.1
        # ran it only with a Litestream binary, which this rig never passed). CashNerd's image
        # restores and claims the writer lease itself at bootstrap (`cashnerd_desk_sync replicate`),
        # so the library's step reports the desk's current epoch and restores nothing.
        storage_id = command[command.index("--storage-id") + 1]
        replica = Path(command[command.index("--replica") + 1].removeprefix("file://"))
        manifest, _ = read_replica_manifest(LocalReplicaStore(replica), storage_id)
        epoch = int(manifest["generation"]) if manifest is not None else 1
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"epoch": epoch}), stderr="")


def _write_wrapper(path: Path) -> Path:
    # argv[1] is a library script under its hardcoded (nonexistent) deploy/user-runtime/. 0.32 runs
    # its placement lifeline (`python -I -c <lifeline> <grace> <command>`) with this interpreter, then
    # wraps the boot in `desk_sync.py replicate ... --exec <python> user_runtime_boot.py ...`;
    # CashNerd's adapter holds the writer lease and supervises Litestream itself after bootstrap,
    # so the wrapper drops that step and execs the adapter with the boot's own arguments.
    path.write_text(
        "#!/bin/sh\n"
        'case "$1" in\n'
        f'  -I|-c) exec "{sys.executable}" "$@" ;;\n'
        '  */desk_sync.py)\n'
        '    while [ "$#" -gt 0 ] && [ "$1" != "--exec" ]; do shift; done\n'
        "    shift 2\n"
        "    ;;\n"
        "esac\n"
        "shift\n"
        f'exec "{sys.executable}" "{ADAPTER}" "$@"\n'
    )
    path.chmod(0o755)
    return path


class Rig:
    """Seeded replica + backend wired to the adapter wrapper."""

    def __init__(self, base: Path) -> None:
        self.base = base
        self.replica = base / "replica"
        self.runtime_root = base / "root"
        self.placement_root = base / "placements"
        self.pgids: list[int] = []
        self.product_port = _free_port()
        self.egress_port = _free_port()
        self.backend: LocalProcessRuntimeBackend | None = None
        self.desk = DeskReplica(
            url=f"file://{self.replica}",
            aws_access_key_id=None,
            aws_secret_access_key=None,
            aws_session_token=None,
            expires_at=None,
        )

    def seed(self) -> None:
        user_dir = _seed_ledger(self.base)
        self.replica.mkdir(mode=0o700)
        result = flush_verify_restore(
            user_dir=user_dir,
            storage_id=SID,
            generation=1,
            replica_store=LocalReplicaStore(self.replica),
            snapshot=True,
        )
        assert result["status"] == "success" and result["durable"] is True, result
        manifest, _ = read_replica_manifest(LocalReplicaStore(self.replica), SID)
        assert manifest is not None and manifest["generation"] == 1

    def edge_env(self) -> dict[str, str]:
        """What the edge puts in the bootstrap frame: egress base URLs + an opaque provider handle."""
        return {
            "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{self.egress_port}/egress/anthropic",
            "ANTHROPIC_AUTH_TOKEN": "handle-synthetic-9901",
        }

    def build_backend(self) -> OwnLedgerLocalProcessRuntimeBackend:
        home = self.base / "home"
        home.mkdir(exist_ok=True)
        extra_env = {
            "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            "HOME": str(home),
            "CASHNERD_RUNTIME_ROOT": str(self.runtime_root),
            "CASHNERD_EGRESS_PORT": str(self.egress_port),
            "CASHNERD_PRODUCT_PORT": str(self.product_port),
            "CASHNERD_GATEWAY_PORT": str(_free_port()),
            "LITESTREAM_BIN": LITESTREAM,
            "FINANCE_CLI_DISABLE_DOTENV": "1",
            "FINANCE_CLI_REQUIRE_DB_ENCRYPTION": "off",
            "PYTHONPATH": f"{REPO}{os.pathsep}{REPO / 'finance-web'}",
        }
        self.backend = OwnLedgerLocalProcessRuntimeBackend(
            placement_root=self.placement_root,
            org_claim_key="test-org-key",
            python=_write_wrapper(self.base / "adapter-wrapper.sh"),
            extra_env=extra_env,
        )
        return self.backend

    def track(self, placement: RuntimePlacement) -> RuntimePlacement:
        assert placement.handle is not None
        self.pgids.append(int(placement.handle))
        return placement

    def runtime_log(self) -> str:
        return _log_tail(self.placement_root / SID / "logs" / "runtime.log")

    def product_log(self) -> str:
        return _log_tail(self.runtime_root / "logs" / "product.log", 8000)

    def cleanup(self) -> None:
        for pgid in self.pgids:
            if _pg_alive(pgid):
                try:
                    os.killpg(pgid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        # The adapter starts the supervisor in its own session, so the library's group
        # kill does not reach it if the adapter is SIGKILLed; sweep by runtime-root path.
        subprocess.run(["pkill", "-KILL", "-f", str(self.runtime_root)], check=False)


async def _edge_session(
    placement: RuntimePlacement,
    bundle: dict[str, Any],
    desk: DeskReplica,
    env: dict[str, str],
    *,
    mode: str | None = None,
    session: Any,
) -> None:
    """Edge side of the tunnel: connect, bootstrap, await ``ready``, then run ``session``."""
    controls: asyncio.Queue[tuple[str, dict[str, Any]]] = asyncio.Queue()

    async with websockets.connect(f"ws://127.0.0.1:{_port_of(placement)}/ws", max_size=None) as ws:

        async def on_control(kind: str, body: dict[str, Any]) -> None:
            await controls.put((kind, body))

        endpoint = TunnelEndpoint(send=ws.send, handler=None, on_control=on_control, odd_ids=False)

        async def pump() -> None:
            async for message in ws:
                await endpoint.feed(message)

        pump_task = asyncio.create_task(pump())
        try:
            frame: dict[str, Any] = {
                "bundle": bundle, "desk": {"url": desk.url}, "env": env, "generation": placement.generation,
            }
            if mode is not None:
                frame["mode"] = mode
            await endpoint.control("bootstrap", frame)
            while True:
                kind, body = await asyncio.wait_for(controls.get(), BOOT_TIMEOUT_SECONDS)
                if kind in ("ready", "failed"):
                    break
            await session(endpoint, controls, kind, body)
        finally:
            pump_task.cancel()
            endpoint.close()


async def _tunnel_get(endpoint: TunnelEndpoint, path: str, headers: list[tuple[str, str]] | None = None):
    response = await endpoint.request("GET", path, [("host", "runtime"), *(headers or [])], b"")
    data = b"".join([chunk async for chunk in response.body])
    return response.status, response.headers, data


async def _tunnel_login(endpoint: TunnelEndpoint):
    """The edge's runtime login (`runtime_router._login_cookie`): the key travels in the body, never the URL."""
    response = await endpoint.request(
        "POST", "/api/auth/local-login", [("host", "runtime"), ("content-type", "application/json")],
        json.dumps({"token": USER_KEY}).encode(),
    )
    data = b"".join([chunk async for chunk in response.body])
    return response.status, response.headers, data


def _bootstrap_and_read(
    placement: RuntimePlacement, rig: Rig, *, billing_rows: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """Bootstrap the adapter over /ws and exercise the product through the tunnel."""
    bundle = json.loads(Path(placement.bundle_path).read_text())
    port = _port_of(placement)
    result: dict[str, Any] = {}

    async def session(endpoint, controls, kind, body) -> None:
        result["ready"] = (kind, body)
        if kind != "ready":
            return
        status, raw = await asyncio.to_thread(_http, "POST", f"http://127.0.0.1:{port}/invocations", b"{}")
        result["invocations"] = (status, json.loads(raw))

        status, _, data = await _tunnel_get(endpoint, "/api/health")
        result["health"] = (status, data)

        status, headers, _ = await _tunnel_login(endpoint)
        result["login_status"] = status
        cookies = [value.split(";", 1)[0] for name, value in headers if name.lower() == "set-cookie"]
        result["cookies"] = cookies
        status, _, data = await _tunnel_get(
            endpoint, "/api/accounts/list", [("cookie", "; ".join(cookies))]
        )
        result["accounts"] = (status, json.loads(data) if status == 200 else data.decode(errors="replace"))

        # Commit barrier from the loopback side (this test process).
        status, raw = await asyncio.to_thread(_http, "POST", f"http://127.0.0.1:{port}/internal/flush", b"")
        result["flush"] = (status, json.loads(raw))
        while True:
            control_kind, control_body = await asyncio.wait_for(controls.get(), 15)
            if control_kind == "due_work":
                result["due_work"] = control_body
                break

        # Billing projection route (the route flushes itself: kept after the due-work revision check's inputs).
        if billing_rows:
            for attempt in ("first", "again"):
                response = await endpoint.request(
                    "POST", "/api/internal/billing-apply",
                    [("host", "runtime"), ("content-type", "application/json")],
                    json.dumps({"rows": billing_rows}).encode(),
                )
                data = b"".join([chunk async for chunk in response.body])
                result[f"billing_{attempt}"] = (response.status, dict(response.headers), json.loads(data))

    try:
        asyncio.run(_edge_session(placement, bundle, rig.desk, rig.edge_env(), session=session))
    except BaseException:
        result["error_logs"] = {"runtime.log": rig.runtime_log(), "product.log": rig.product_log()}
        raise
    return result


@pytest.fixture(scope="module")
def rig():
    # Short base path: the supervisor's unix control socket lives under the runtime root
    # and macOS caps AF_UNIX paths at 104 bytes (pytest's tmp_path is too long).
    base = Path(tempfile.mkdtemp(prefix="img-", dir="/tmp"))
    instance = Rig(base)
    try:
        instance.seed()
        instance.build_backend()
        yield instance
    finally:
        instance.cleanup()
        shutil.rmtree(base, ignore_errors=True)


@pytest.fixture(scope="module")
def started(rig: Rig) -> RuntimePlacement:
    assert rig.backend is not None
    try:
        placement = rig.backend.start(SID, _identity(), rig.desk)
    except BaseException:
        print(rig.runtime_log())
        raise
    return rig.track(placement)


@requires_litestream
def test_library_backend_starts_adapter(rig: Rig, started: RuntimePlacement) -> None:
    backend = rig.backend
    assert backend is not None
    assert started.state == "ready" and started.backend == "local-process"
    assert started.generation == 1
    assert started.url == f"http://127.0.0.1:{_port_of(started)}"
    assert backend.store.get(SID) == started
    assert backend.health(started) is True

    # The handle is the adapter's own process group (library: start_new_session=True).
    pgid = int(started.handle or 0)
    assert pgid > 0 and _pg_alive(pgid) and os.getpgid(pgid) == pgid

    bundle_path = Path(started.bundle_path)
    assert stat.S_IMODE(bundle_path.stat().st_mode) == 0o600
    bundle = load_user_runtime_credentials({USER_RUNTIME_CREDENTIALS_FILE_ENV: str(bundle_path)})
    assert bundle is not None and bundle.storage_id == SID
    assert bundle.user.risk_user_id == int(SID) and bundle.user.key == USER_KEY
    assert bundle.desk.url == rig.desk.url

    # Adapter liveness only: nothing is bootstrapped, the product is not started.
    port = _port_of(started)
    assert json.loads(_http("GET", f"http://127.0.0.1:{port}/ping")[1]) == {"status": "Healthy"}
    state = json.loads(_http("POST", f"http://127.0.0.1:{port}/invocations", b"{}")[1])
    assert state["state"] == "awaiting_bootstrap"
    # Same identity + desk while healthy: the library reuses the placement.
    assert backend.start(SID, _identity(), rig.desk) == started


@requires_litestream
def test_bootstrap_serves_seeded_account_and_flushes_durably(rig: Rig, started: RuntimePlacement) -> None:
    billing_rows = [
        {
            "source": "promo", "provider": None, "amount_usd6": 1_000_000, "credit_delta_usd6": 1_000_000,
            "idempotency_key": "img-promo", "stripe_payment_intent_id": None, "stripe_event_id": None,
            "notes": "image test", "created_at": "2026-10-23 12:00:00",
        }
    ]
    result = _bootstrap_and_read(started, rig, billing_rows=billing_rows)
    logs = result.get("error_logs") or {"runtime.log": rig.runtime_log(), "product.log": rig.product_log()}
    context = f"\n--- runtime.log ---\n{logs['runtime.log']}\n--- product.log ---\n{logs['product.log']}"

    # Seed manifest generation 1; the hosted writer claim bumps it to 2.
    ready_kind, ready_body = result["ready"]
    assert ready_kind == "ready" and ready_body["generation"] == 2, (result["ready"], context)
    timings = ready_body["timings"]
    scalar_keys = {"start_ms", "claim_ms", "restore_ms", "product_ms", "total_ms"}
    assert scalar_keys | {"restore_split_ms", "warm"} <= set(timings), (timings, context)
    assert all(type(timings[key]) is int and timings[key] >= 0 for key in scalar_keys), timings
    assert timings["warm"]["used"] is True, timings
    assert all(type(timings["warm"][key]) is int and timings["warm"][key] >= 0
               for key in ("supervisor_ms", "boot_ms", "web_ms")), timings
    assert timings["restore_split_ms"] and all(type(value) is int and value >= 0
                                             for value in timings["restore_split_ms"].values()), timings
    assert timings["total_ms"] >= timings["restore_ms"], timings
    assert result["invocations"] == (
        200,
        {"state": "ready", "generation": 2, "timings": timings},
    ), context
    assert result["health"][0] == 200, context

    assert result["login_status"] == 204, context
    assert any(cookie.startswith("cashnerd_session=") for cookie in result["cookies"]), result["cookies"]
    status, payload = result["accounts"]
    assert status == 200, payload
    accounts = payload["accounts"]
    assert any(
        row.get("id") == ACCOUNT_ID and row.get("name") == "Synth Checking" for row in accounts
    ), accounts

    status, flush = result["flush"]
    assert status == 200 and flush["durable"] is True, flush
    assert flush["status"] == "success", flush
    due = result["due_work"]
    assert due["storage_id"] == SID and due["generation"] == 2, due
    assert due["current_revision"] == flush["current_revision"], (due, flush)

    # The cutover's billing projection route: applied once, a re-POST reports the duplicate; both runtime-durable.
    status, headers, body = result["billing_first"]
    assert status == 200 and {k.lower(): v for k, v in headers.items()}.get("x-cashnerd-durable") == "true", (result["billing_first"], context)
    assert [item["idempotency_key"] for item in body["applied"]] == ["img-promo"] and body["already_applied"] == [], body
    status, headers, body = result["billing_again"]
    assert status == 200 and {k.lower(): v for k, v in headers.items()}.get("x-cashnerd-durable") == "true", (result["billing_again"], context)
    assert body["applied"] == [] and body["already_applied"] == ["img-promo"], body

    # Lease writer.json is held by the hosted runtime.
    writer = json.loads((rig.replica / "users" / SID / "writer.json").read_text())
    assert writer["kind"] == "hosted" and writer["generation"] == 2, writer

    # Runtime root secrets are 0600.
    for name in ("bundle.json",):
        assert stat.S_IMODE((rig.runtime_root / name).stat().st_mode) == 0o600


def test_placed_runtime_children_get_no_bundle_or_edge_approval_transport(tmp_path: Path) -> None:
    from infra.user_runtime.user_runtime_boot import build_boot_env

    inherited = {
        "PATH": "/usr/bin:/bin",
        "HANK_USER_RUNTIME_CREDENTIALS_FILE": str(tmp_path / "bundle.json"),
        "HANK_APPROVALS_EGRESS_URL": "http://127.0.0.1:9/egress/approvals",
        "HANK_APPROVAL_TRANSPORT": "local",
    }
    bundle = {"storage_id": SID, "user": {"key": USER_KEY, "channel": "web", "email": "s@example.invalid", "role": "owner"}}
    env = build_boot_env(
        bundle=bundle, storage_id=SID, user_dir=tmp_path / "users" / SID,
        host="127.0.0.1", port=1, gateway_port=2, base_env=inherited,
    )

    assert not {"HANK_USER_RUNTIME_CREDENTIALS_FILE", "HANK_APPROVALS_EGRESS_URL", "HANK_APPROVAL_TRANSPORT"} & set(env)
    assert env["GATEWAY_APPROVAL_DB_PATH"].endswith("gateway/gateway/approvals.sqlite3")
    assert json.loads(env["GATEWAY_USER_KEYS"])[0]["role"] == "owner"


@requires_litestream
def test_replace_then_stop_terminates_process_groups(rig: Rig, started: RuntimePlacement) -> None:
    backend = rig.backend
    assert backend is not None
    old_pgid = int(started.handle or 0)
    old_port = _port_of(started)
    product_log = rig.runtime_root / "logs" / "product.log"
    assert product_log.exists(), "bootstrap test must have started the product first"

    replaced = rig.track(backend.replace(started))
    # replace() returns after the old group was stopped (SIGTERM, up to 10 s, then SIGKILL).
    assert replaced.generation == 2 and replaced.state == "ready"
    assert _port_of(replaced) != old_port
    assert replaced.handle is not None and int(replaced.handle) != old_pgid
    assert backend.store.get(SID) == replaced
    gone_after = _wait_pg_gone(old_pgid)
    with pytest.raises(ProcessLookupError):
        os.killpg(old_pgid, 0)
    assert gone_after < 15

    # The old adapter's SIGTERM path ran the supervisor's final Tier-2 flush (or was
    # SIGKILLed at 10 s); the log shows which. Print it for the QA note.
    log_text = product_log.read_text(errors="replace")
    final_flush_lines = [line for line in log_text.splitlines() if "final_flush=" in line]
    print(f"old group gone {gone_after:.2f}s after replace(); final_flush lines: {final_flush_lines}")
    assert final_flush_lines, f"old runtime never logged final_flush= (SIGKILLed?)\n{log_text[-4000:]}"
    final = json.loads(final_flush_lines[-1].split("final_flush=", 1)[1])
    assert final.get("durable") is True, final

    # The final flush released the lease: writer.json stays as a released tombstone, so
    # the replacement (a different holder) can claim immediately instead of waiting out the TTL.
    writer, _ = read_writer(LocalReplicaStore(rig.replica), SID)
    assert writer is not None and writer.get("released_at"), writer
    assert writer["lease_expires_at"] <= writer["released_at"], writer

    # Replacement is a fresh adapter (awaiting bootstrap) on a new port.
    port = _port_of(replaced)
    assert json.loads(_http("POST", f"http://127.0.0.1:{port}/invocations", b"{}")[1])["state"] == "awaiting_bootstrap"
    assert backend.health(replaced) is True

    # Bootstrapping the replacement reclaims the released lease at once (no TTL wait):
    # the manifest generation advances past the old runtime's and the ledger is intact.
    again = _bootstrap_and_read(replaced, rig)
    assert again["ready"][0] == "ready" and again["ready"][1]["generation"] == 3, (again["ready"], rig.product_log())
    assert again["ready"][1]["timings"]["total_ms"] >= again["ready"][1]["timings"]["restore_ms"], again["ready"]
    assert again["accounts"][0] == 200
    assert any(row.get("id") == ACCOUNT_ID for row in again["accounts"][1]["accounts"])
    assert again["flush"][1]["durable"] is True, again["flush"]
    assert again["flush"][1]["current_revision"] > final["current_revision"], (again["flush"], final)

    new_pgid = int(replaced.handle or 0)
    stopped = backend.stop(replaced)
    assert stopped.state == "stopped" and stopped.handle is None
    stored = backend.store.get(SID)
    assert stored is not None and stored.state == "stopped" and stored.handle is None
    assert stored.generation == 2
    _wait_pg_gone(new_pgid)
    # stop() (SIGTERM to the adapter group) also ran the supervisor's final flush and released the lease.
    assert product_log.read_text(errors="replace").count("final_flush=") == 2
    writer, _ = read_writer(LocalReplicaStore(rig.replica), SID)
    assert writer is not None and writer.get("released_at") and writer["generation"] == 3, writer
    assert backend.health(stored) is False


def test_start_rejects_identity_storage_mismatch(tmp_path: Path) -> None:
    backend = LocalProcessRuntimeBackend(
        placement_root=tmp_path / "placements",
        org_claim_key="test-org-key",
        python=_write_wrapper(tmp_path / "adapter-wrapper.sh"),
        extra_env={"PATH": "/usr/bin:/bin"},
    )
    desk = DeskReplica(
        url=f"file://{tmp_path / 'replica'}",
        aws_access_key_id=None,
        aws_secret_access_key=None,
        aws_session_token=None,
        expires_at=None,
    )
    with pytest.raises(ValueError, match="storage_id must match identity.risk_user_id"):
        backend.start("9901", _identity("9901", risk_user_id=9902), desk)
    assert backend.store.get("9901") is None
    assert not (tmp_path / "placements" / "9901" / "bundle.json").exists()


def _listener_env(port: int) -> str:
    """Environment of the process listening on ``port`` (same-user ``ps eww``)."""
    pids = subprocess.run(
        ["lsof", "-ti", f"tcp:{port}", "-sTCP:LISTEN"], capture_output=True, text=True, check=False
    ).stdout.split()
    assert pids, f"nothing listens on {port}"
    return subprocess.run(["ps", "eww", "-p", pids[0]], capture_output=True, text=True, check=True).stdout


@requires_litestream
def test_shadow_mode_boots_read_only_without_lease_or_egress() -> None:
    base = Path(tempfile.mkdtemp(prefix="shd-", dir="/tmp"))
    shadow_rig = Rig(base)
    try:
        shadow_rig.seed()
        backend = shadow_rig.build_backend()
        store = LocalReplicaStore(shadow_rig.replica)
        before, _ = read_replica_manifest(store, SID)
        assert before is not None
        writer_path = shadow_rig.replica / "users" / SID / "writer.json"
        assert not writer_path.exists()

        placement = shadow_rig.track(backend.start(SID, _identity(), shadow_rig.desk))
        port = _port_of(placement)
        bundle = json.loads(Path(placement.bundle_path).read_text())
        result: dict[str, Any] = {}

        async def session(endpoint, controls, kind, body) -> None:
            result["ready"] = (kind, body)
            if kind != "ready":
                return
            status, raw = await asyncio.to_thread(_http, "POST", f"http://127.0.0.1:{port}/invocations", b"{}")
            result["invocations"] = (status, json.loads(raw))
            status, _, data = await _tunnel_get(endpoint, "/api/health")
            result["health"] = (status, data)

            status, headers, _ = await _tunnel_login(endpoint)
            cookies = [value.split(";", 1)[0] for name, value in headers if name.lower() == "set-cookie"]
            status, _, data = await _tunnel_get(endpoint, "/api/accounts/list", [("cookie", "; ".join(cookies))])
            result["accounts"] = (status, json.loads(data) if status == 200 else data.decode(errors="replace"))

            # A write through the product is refused read-only (db.connect() opens the ledger query_only).
            goal = json.dumps({"name": "shadow-write", "target": 1000.0}).encode()
            response = await endpoint.request(
                "POST", "/api/goals",
                [("host", "runtime"), ("content-type", "application/json"), ("cookie", "; ".join(cookies))], goal,
            )
            result["write"] = (response.status, b"".join([chunk async for chunk in response.body]))

            result["egress"] = await asyncio.to_thread(
                _http, "POST", f"http://127.0.0.1:{shadow_rig.egress_port}/egress/anthropic/v1/messages", b"{}"
            )
            result["flush"] = await asyncio.to_thread(_http, "POST", f"http://127.0.0.1:{port}/internal/flush", b"")
            result["due_work"] = await endpoint.request(
                "POST", "/api/internal/due-work", [("host", "runtime")],
                json.dumps({"kind": "reminder", "user_id": SID}).encode(),
            )
            result["due_work"] = (
                result["due_work"].status, b"".join([chunk async for chunk in result["due_work"].body])
            )
            result["product_env"] = await asyncio.to_thread(_listener_env, shadow_rig.product_port)

        try:
            asyncio.run(_edge_session(placement, bundle, shadow_rig.desk, shadow_rig.edge_env(), session=session, mode="shadow"))
        except BaseException:
            print(shadow_rig.runtime_log(), shadow_rig.product_log())
            raise
        context = f"\n--- runtime.log ---\n{shadow_rig.runtime_log()}\n--- product.log ---\n{shadow_rig.product_log()}"

        kind, body = result["ready"]
        assert kind == "ready" and body["mode"] == "shadow" and body["generation"] == before["generation"], (body, context)
        assert set(body["timings"]) == {"restore_ms", "product_ms", "total_ms", "warm"}, body
        assert body["timings"]["warm"] == {"used": False}, body
        status, invocation = result["invocations"]
        assert status == 200 and invocation["state"] == "ready" and invocation["mode"] == "shadow", invocation
        assert result["health"][0] == 200, context
        status, payload = result["accounts"]
        assert status == 200 and any(row.get("id") == ACCOUNT_ID for row in payload["accounts"]), (payload, context)

        # No writer lease was claimed; nothing was replicated.
        assert not writer_path.exists()
        write_status, write_body = result["write"]
        refusal_text = write_body.lower()
        assert write_status in (500, 503) and (b"readonly" in refusal_text or b"read_only" in refusal_text), (
            write_status, write_body, context,
        )
        env_dump = result["product_env"]
        assert "CASHNERD_LOCAL_READONLY=1" in env_dump and "CASHNERD_RUNTIME_INTERNAL=1" in env_dump, context
        assert "CASHNERD_RUNTIME_FLUSH_URL" not in env_dump

        egress_status, egress_body = result["egress"]
        assert egress_status == 403 and json.loads(egress_body) == {"error": "shadow_mode"}, result["egress"]
        flush_status, flush_body = result["flush"]
        assert flush_status == 409 and json.loads(flush_body) == {"error": "shadow_mode"}, result["flush"]
        assert result["due_work"][0] == 409, result["due_work"]

        from finance_cli.db import connect

        with connect(
            db_path=shadow_rig.runtime_root / "user-data" / "users" / SID / "finance.db", expected_user_id=SID
        ) as conn:
            assert conn.execute("SELECT COUNT(*) FROM goals").fetchone()[0] == 0

        pgid = int(placement.handle or 0)
        backend.stop(placement)
        _wait_pg_gone(pgid)
        assert "final_flush=" not in shadow_rig.product_log()
        assert not writer_path.exists()
        after, _ = read_replica_manifest(store, SID)
        assert after is not None and after["revision"] == before["revision"], (before["revision"], after)
        assert after["generation"] == before["generation"]
    finally:
        shadow_rig.cleanup()
        shutil.rmtree(base, ignore_errors=True)


def _adapter_standin(base: Path) -> Path:
    """A real launch-pipe child: imports are gated, launch records argv/env, EOF exits cleanly."""
    script = base / "supervisor.py"
    script.write_text(
        """import json, os, pathlib, sys, time
base = pathlib.Path(os.environ["ADAPTER_TEST_EVENTS"])
(base / "entered").write_text(json.dumps(dict(os.environ)))
while not (base / "allow-ready").exists():
    time.sleep(0.01)
if (base / "fail-ready").exists():
    sys.exit(7)
ready_fd = int(sys.argv[sys.argv.index("--ready-fd") + 1])
os.write(ready_fd, json.dumps({"warm_ms": 11, "boot": {"warm_ms": 22, "web": {"warm_ms": 33}}}).encode() + b"\\n")
os.close(ready_fd)
line = sys.stdin.buffer.readline()
if not line:
    (base / "aborted").write_text("yes")
    sys.exit(0)
payload = json.loads(line)
(base / "launched.json").write_text(json.dumps(payload))
argv = payload["argv"]
status = pathlib.Path(argv[argv.index("--status-file") + 1])
status.write_text(json.dumps({"phase": "replicating", "generation": 42,
    "timings_ms": {"start": 1, "claim": 2, "restore": 3, "restore_split": {"fetch": 2, "swap": 1}}}))
while True:
    time.sleep(1)
"""
    )
    return script


def _adapter_process(tmp_path: Path, standin: Path) -> tuple[subprocess.Popen, int, Path]:
    port = _free_port()
    root = tmp_path / "runtime"
    environ = {
        **os.environ,
        "PYTHONPATH": f"{REPO}{os.pathsep}{REPO / 'finance-web'}",
        "CASHNERD_RUNTIME_ROOT": str(root),
        "CASHNERD_EGRESS_PORT": str(_free_port()),
        "CASHNERD_DESK_SYNC_PATH": str(standin),
        "ADAPTER_TEST_EVENTS": str(tmp_path),
    }
    process = subprocess.Popen(
        [sys.executable, str(ADAPTER), "--host", "127.0.0.1", "--port", str(port)],
        env=environ, cwd=REPO, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    return process, port, root


def _wait_file(path: Path, process: subprocess.Popen) -> None:
    deadline = time.monotonic() + 20
    while not path.exists():
        assert process.poll() is None, f"child exited {process.returncode} before {path.name}"
        assert time.monotonic() < deadline, f"timed out waiting for {path.name}"
        time.sleep(0.01)


def test_adapter_ping_waits_for_warm_chain_without_creating_user_state(tmp_path: Path) -> None:
    process, port, root = _adapter_process(tmp_path, _adapter_standin(tmp_path))
    try:
        _wait_file(tmp_path / "entered", process)
        with pytest.raises(urllib.error.URLError):
            _http("GET", f"http://127.0.0.1:{port}/ping")
        assert {path.relative_to(root).as_posix() for path in root.rglob("*")} == {"logs", "logs/product.log"}
        environ = json.loads((tmp_path / "entered").read_text())
        assert environ["USER_DATA_DIR"] == str(root / "user-data")
        assert environ["CASHNERD_RUNTIME_INTERNAL"] == "1"
        assert environ["CASHNERD_RUNTIME_FLUSH_URL"].endswith(f":{port}/internal/flush")
        (tmp_path / "allow-ready").touch()
        deadline = time.monotonic() + 20
        while True:
            try:
                status, body = _http("GET", f"http://127.0.0.1:{port}/ping")
                break
            except urllib.error.URLError:
                assert process.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.01)
        assert status == 200 and json.loads(body)["status"] == "Healthy"
        assert stat.S_IMODE((root / "logs" / "product.log").stat().st_mode) == 0o600
        assert not (tmp_path / "launched.json").exists()
    finally:
        (tmp_path / "allow-ready").touch()
        process.terminate()
        process.wait(timeout=20)
    assert (tmp_path / "aborted").exists()


def test_adapter_warm_failure_never_serves_ping_and_exits_nonzero(tmp_path: Path) -> None:
    (tmp_path / "allow-ready").touch()
    (tmp_path / "fail-ready").touch()
    process, port, _ = _adapter_process(tmp_path, _adapter_standin(tmp_path))
    try:
        assert process.wait(timeout=20) != 0
        with pytest.raises(urllib.error.URLError):
            _http("GET", f"http://127.0.0.1:{port}/ping")
        assert not (tmp_path / "launched.json").exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


@pytest.mark.parametrize("initial_chain", ["prewarmed", "missing", "exited"])
def test_adapter_bootstrap_launches_warm_supervisor_with_exact_command_and_timings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, initial_chain: str,
) -> None:
    from infra.user_runtime.agentcore import container_adapter as adapter_module

    (tmp_path / "allow-ready").touch()
    standin = _adapter_standin(tmp_path)
    root = tmp_path / "runtime"
    config = adapter_module.AdapterConfig(
        root=root, desk_sync=standin, cwd=REPO,
        image_env={**os.environ, "ADAPTER_TEST_EVENTS": str(tmp_path)},
    )
    monkeypatch.setattr(adapter_module, "bundle_from_json", lambda _: SimpleNamespace(storage_id=SID))
    monkeypatch.setattr(adapter_module, "write_user_runtime_credentials", lambda *_: None)
    monkeypatch.setattr(adapter_module.secrets, "token_hex", lambda _: "fixed-holder")

    async def exercise() -> None:
        adapter = adapter_module.RuntimeAdapter(config)
        async def healthy() -> bool:
            return True
        monkeypatch.setattr(adapter, "product_healthy", healthy)
        try:
            if initial_chain != "missing":
                await adapter.prepare_warm()
                assert adapter.warm_child is not None
                if initial_chain == "exited":
                    adapter.warm_child.abort()
            adapter.bootstrap_at = time.monotonic()
            await adapter.bootstrap({
                "bundle": {}, "desk": {"url": "file:///replica"},
                "env": {"BOOTSTRAP_ONLY": "launch-value"}, "control_hint": {"current_revision": 8},
            }, 7)
            assert adapter.state == "ready", adapter.failure
            payload = json.loads((tmp_path / "launched.json").read_text())
            boot = [
                sys.executable, str(config.boot), "--bundle", str(root / "bundle.json"),
                "--host", "127.0.0.1", "--port", str(config.product_port),
                "--gateway-port", str(config.gateway_port),
            ]
            assert payload["argv"] == [
                sys.executable, str(standin), "replicate", "--storage-id", SID,
                "--user-dir", str(root / "user-data" / "users" / SID), "--generation", "7",
                "--replica", "file:///replica", "--writer-kind", "hosted",
                "--holder-id", f"hosted-{SID}-g7-fixed-holder",
                "--ttl-seconds", str(config.writer_ttl_seconds),
                "--heartbeat-seconds", str(config.writer_heartbeat_seconds),
                "--litestream", config.litestream_bin, "--control-socket", str(adapter.socket_path),
                "--status-file", str(adapter.status_path), "--expect-revision", "8", "--exec", *boot,
            ]
            assert payload["cwd"] == str(REPO)
            assert payload["env"]["BOOTSTRAP_ONLY"] == "launch-value"
            assert "BOOTSTRAP_ONLY" not in json.loads((tmp_path / "entered").read_text())
            timings = adapter.ready_body()["timings"]
            assert adapter.generation == 42
            assert timings["start_ms"] == 1 and timings["claim_ms"] == 2 and timings["restore_ms"] == 3
            assert timings["restore_split_ms"] == {"fetch": 2, "swap": 1}
            # Only a chain that was already warm when bootstrap arrived counts as used.
            used = initial_chain == "prewarmed"
            assert timings["warm"] == {"used": used, "supervisor_ms": 11, "boot_ms": 22, "web_ms": 33}
            assert timings["product_ms"] >= 0 and timings["total_ms"] >= timings["product_ms"]
        finally:
            await adapter.close()
    asyncio.run(exercise())


def test_adapter_returns_set_cookie_but_never_replays_it(tmp_path: Path) -> None:
    """A product Set-Cookie reaches the caller; a later cookie-less tunnel request reaches the product cookie-less."""
    from infra.user_runtime.agentcore import container_adapter as adapter_module
    from agent_gateway.runtime_tunnel import TunnelRequest

    seen: list[str] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").lower()
        seen.append(next((line.split(":", 1)[1].strip() for line in head.split("\r\n") if line.startswith("cookie:")), ""))
        writer.write(b"HTTP/1.1 200 OK\r\nSet-Cookie: session_id=abc; Path=/; HttpOnly\r\n"
                     b"Content-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
        writer.close()

    async def exercise() -> None:
        port = _free_port()
        server = await asyncio.start_server(handle, "127.0.0.1", port)
        adapter = adapter_module.RuntimeAdapter(adapter_module.AdapterConfig(root=tmp_path / "runtime", product_port=port))
        adapter.state = "ready"
        try:
            replies = []
            for path in ("/api/auth/local-login", "/api/health"):
                response = await adapter.product_request(TunnelRequest("GET", path, [], b""))
                body = b"".join([chunk async for chunk in response.body])
                replies.append((response.status, dict((k.lower(), v) for k, v in response.headers), body))
        finally:
            await adapter.client.aclose()
            server.close()
            await server.wait_closed()
        assert replies[0][1]["set-cookie"].startswith("session_id=abc")
        assert [status for status, _, _ in replies] == [200, 200]
        assert seen == ["", ""]
        assert list(adapter.client.cookies.jar) == []

    asyncio.run(exercise())


def test_adapter_shadow_aborts_warm_chain_before_restore(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from infra.user_runtime.agentcore import container_adapter as adapter_module

    (tmp_path / "allow-ready").touch()
    config = adapter_module.AdapterConfig(
        root=tmp_path / "runtime", desk_sync=_adapter_standin(tmp_path), cwd=REPO,
        image_env={**os.environ, "ADAPTER_TEST_EVENTS": str(tmp_path)},
    )
    monkeypatch.setattr(adapter_module, "bundle_from_json", lambda _: SimpleNamespace(storage_id=SID))
    monkeypatch.setattr(adapter_module, "write_user_runtime_credentials", lambda *_: None)

    async def exercise() -> None:
        adapter = adapter_module.RuntimeAdapter(config)
        try:
            await adapter.prepare_warm()
            child = adapter.warm_child
            assert child is not None
            async def restore(*_args) -> None:
                assert child.process.poll() == 0
                assert (tmp_path / "aborted").exists()
                assert not (tmp_path / "launched.json").exists()
                raise adapter_module._BootFailure({"error": "restore_failed"})
            monkeypatch.setattr(adapter, "restore_shadow", restore)
            adapter.mode = "shadow"
            await adapter.bootstrap({"bundle": {}, "desk": {"url": "file:///replica"}}, 1)
            assert adapter.state == "failed" and adapter.failure == {"error": "restore_failed"}
            assert not adapter.warm_used
        finally:
            await adapter.close()
    asyncio.run(exercise())
