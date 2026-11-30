"""Provider boundaries. Lifecycle mutations are submitted once, never retried here."""

import asyncio
import base64
import json
import os
import shlex
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import quote

import httpx

from .tools import INSTALL


@dataclass(frozen=True)
class ProviderSpec:
    env: tuple[str, ...]
    extra: str | None
    lifecycles: tuple[str, ...]
    notes: str


SPECS = {
    "tensorlake": ProviderSpec(
        ("TENSORLAKE_API_KEY",),
        "tensorlake",
        ("fresh", "disk", "memory", "resume"),
        "Memory snapshots require account access; resume keeps the sandbox ID.",
    ),
    "modal": ProviderSpec(
        ("MODAL_TOKEN_ID", "MODAL_TOKEN_SECRET"),
        "modal",
        ("fresh", "disk", "memory"),
        "Memory snapshots require access and stop the source; restoring creates a new ID. No same-ID resume in this adapter.",
    ),
    "boat": ProviderSpec(
        ("BOAT_API_KEY", "BOAT_ORG"),
        None,
        ("fresh", "disk", "resume"),
        "Disk forks use an archived source. Stop/resume reboots from disk; no RAM preservation claim.",
    ),
    "blaxel": ProviderSpec(
        ("BL_API_KEY", "BL_WORKSPACE"),
        "blaxel",
        ("fresh", "memory"),
        "Snapshots capture RAM and filesystem and require preview access. No disk-only fork or explicit pause test in this adapter.",
    ),
    "beam": ProviderSpec(
        ("BEAM_API_KEY",),
        "beam",
        ("fresh", "disk", "resume"),
        "Uses Beam VMs, not Beam serverless Sandboxes. Disk snapshots and same-ID memory-preserving pause/resume.",
    ),
    "exe": ProviderSpec(
        ("EXE_API_KEY",),
        None,
        ("fresh", "disk", "resume"),
        "Uses HTTPS API. The token must permit new, ls, ssh, cp, pause, resume and rm. Disk copies and same-ID resume.",
    ),
    "vercel": ProviderSpec(
        ("VERCEL_TOKEN", "VERCEL_TEAM_ID", "VERCEL_PROJECT_ID"),
        "vercel",
        ("fresh", "disk", "resume"),
        "Native Python SDK; filesystem snapshots and same-name filesystem resume. No RAM snapshot operation.",
    ),
}


class ProviderError(RuntimeError):
    def __init__(
        self, message, status=None, *, terminal=False, domain=None, retry_after=None
    ):
        super().__init__(message)
        self.status_code = status
        self.terminal = terminal
        self.domain = domain
        self.retry_after = retry_after


@dataclass
class Command:
    stdout: str
    stderr: str = ""
    exit_code: int = 0
    observation: dict = field(default_factory=dict)


class Provider:
    """IDs and snapshot references are JSON values persisted in the ownership ledger."""

    tools_install = INSTALL
    resume_memory = True
    native_tools_build = False
    release_snapshot_source = False
    cleanup_concurrency = 1
    cleanup_timeout = None
    control_concurrency = 32
    control_requests_per_second = 32

    def __init__(self, config):
        self.config = config
        self.handles: dict[str, Any] = {}

    async def close(self):
        pass

    async def release(self, sid):
        pass

    async def prepare(self):
        """Optional image build before measured VM creation."""
        return None

    async def check_capacity(self, additional):
        return None

    async def tools_snapshot(self, sid, name):
        return await self.snapshot(sid, "disk", name)

    async def start_service(self, sid, command, log_path):
        launcher = (
            "import subprocess;f=open(" + repr(log_path) + ", 'ab');"
            "p=subprocess.Popen("
            + repr(["bash", "-lc", command])
            + ",stdout=f,stderr=f,stdin=subprocess.DEVNULL,start_new_session=True);print(p.pid)"
        )
        result = await self.exec(
            sid, "$(command -v sudo || true) python3 -c " + shlex.quote(launcher), 30
        )
        if result.exit_code != 0:
            raise ProviderError("Service launch failed: " + result.stderr[-1000:])
        return int(result.stdout.strip())

    async def pause(self, sid):
        raise NotImplementedError

    async def resume(self, sid):
        raise NotImplementedError

    async def snapshot(self, sid, kind, name):
        raise NotImplementedError

    async def delete_snapshot(self, ref):
        raise NotImplementedError

    async def snapshot_absent(self, ref):
        raise NotImplementedError

    async def absent_many(self, ids):
        # The runner passes only one cleanup-concurrency-sized chunk.
        absent = await asyncio.gather(*(self.absent(sid) for sid in ids))
        return {sid for sid, gone in zip(ids, absent) if gone}


class Tensorlake(Provider):
    release_snapshot_source = True
    cleanup_concurrency = 16
    cleanup_timeout = 90

    def __init__(self, config):
        super().__init__(config)
        from tensorlake.sandbox import AsyncSandboxClient

        self.client = AsyncSandboxClient(
            api_key=os.environ["TENSORLAKE_API_KEY"], max_retries=0, request_timeout=180
        )

    async def release(self, sid):
        handle = self.handles.pop(sid, None)
        if handle is not None:
            handle.close()

    async def close(self):
        for sid in list(self.handles):
            await self.release(sid)
        await self.client.close()

    async def check_capacity(self, additional):
        reserve = self.config.get("customer_headroom", 0)
        if not reserve:
            return None
        process = await asyncio.to_thread(
            subprocess.run, ["tl", "usage", "--output", "json"],
            capture_output=True, text=True, timeout=30, check=True,
        )
        running = json.loads(process.stdout)["runningSandboxes"]
        if type(running) is not int or running < 0:
            raise ProviderError("Tensorlake usage returned an invalid running count")
        limit = self.config["organization_sandbox_limit"]
        return {
            "running_sandboxes": running,
            "additional_sandboxes": additional,
            "organization_sandbox_limit": limit,
            "customer_headroom": reserve,
            "admitted": additional <= limit - reserve and running + additional <= limit,
        }

    async def create(self, name, ref=None):
        ref = ref or self.config.get("prepared_ref")
        options = dict(
            name=name,
            timeout_secs=self.config["ttl_seconds"],
            startup_timeout=180,
            request_timeout=180,
            cancel_on_timeout=True,
            poll_interval=0.1,
        )
        if ref:
            options["snapshot_id"] = ref["id"]
        else:
            options.update(
                image=self.config.get("image") or "tensorlake/ubuntu-minimal",
                cpus=self.config["cpus"],
                memory_mb=self.config["memory_mb"],
                disk_mb=self.config["disk_mb"],
            )
        sb = await self.client.create_and_connect(**options)
        self.handles[sb.sandbox_id] = sb
        return sb.sandbox_id

    async def exec(self, sid, command, timeout=180):
        if sid not in self.handles:
            self.handles[sid] = await self.client.connect(sid, request_timeout=2500)
        r = await self.handles[sid].run(
            "bash", ["-lc", command], timeout=timeout, user="root"
        )
        return Command(r.stdout, r.stderr, r.exit_code)

    async def start_service(self, sid, command, log_path):
        if sid not in self.handles:
            self.handles[sid] = await self.client.connect(sid, request_timeout=2500)
        # Native process ownership keeps this service beyond a short exec deadline.
        process = await self.handles[sid].start_process(
            "bash",
            ["-lc", command + " >> " + shlex.quote(log_path) + " 2>&1"],
            user="root",
            restart={"policy": "never"},
        )
        return process.pid

    async def inventory(self):
        return [
            {"id": entry.sandbox_id, "name": entry.name, "status": str(entry.status)}
            for entry in await self.client.list()
        ]

    async def absent(self, sid):
        try:
            info = (await self.client.get(sid)).value
            return str(info.status) in (
                "SandboxStatus.TERMINATED",
                "SandboxStatus.FAILED",
            )
        except Exception as exc:
            if type(exc).__name__ == "SandboxNotFoundError":
                return True
            raise

    async def delete(self, sid):
        await self.client.delete(sid)

    async def pause(self, sid):
        await self.client.suspend(sid, timeout=180, poll_interval=1)
        await self.release(sid)

    async def resume(self, sid):
        await self.client.resume(sid, timeout=180, poll_interval=0.1)
        return sid

    async def snapshot(self, sid, kind, name):
        from tensorlake.sandbox import SnapshotType

        value = (
            await self.client.snapshot_and_wait(
                sid,
                snapshot_type=SnapshotType.MEMORY
                if kind == "memory"
                else SnapshotType.FILESYSTEM,
                timeout=180,
                wait_until="completed",
            )
        ).value
        return {"id": value.snapshot_id, "kind": kind}

    async def delete_snapshot(self, ref):
        await self.client.delete_snapshot(ref["id"])

    async def snapshot_absent(self, ref):
        try:
            await self.client.get_snapshot(ref["id"])
            return False
        except Exception as exc:
            if (
                getattr(exc, "status_code", None) == 404
                or "NotFound" in type(exc).__name__
            ):
                return True
            raise


class Modal(Provider):
    def __init__(self, config):
        super().__init__(config)
        import modal

        self.modal = modal
        self.app = None

    async def prepare(self):
        self.app = await self.modal.App.lookup.aio(
            self.config["modal_app"], create_if_missing=True
        )
        return {"app": self.config["modal_app"], "timed": False}

    async def create(self, name, ref=None):
        ref = ref or self.config.get("prepared_ref")
        m = self.modal
        if ref and ref["kind"] == "memory":
            sb = await m.Sandbox._experimental_from_snapshot.aio(
                m.SandboxSnapshot.from_id(ref["id"]), name=name
            )
        else:
            if self.app is None:
                self.app = await m.App.lookup.aio(
                    self.config["modal_app"], create_if_missing=True
                )
            image = (
                m.Image.from_id(ref["id"])
                if ref
                else (
                    m.Image.from_id(self.config["image"])
                    if self.config.get("image")
                    else m.Image.debian_slim(python_version="3.11")
                )
            )
            sb = await m.Sandbox.create.aio(
                "sleep",
                "infinity",
                app=self.app,
                image=image,
                runtime="vm",
                cpu=self.config["cpus"],
                memory=self.config["memory_mb"],
                timeout=self.config["ttl_seconds"],
                _experimental_enable_snapshot=True,
                name=name,
                tags={"sandbox_bench": self.config["run_id"]},
            )
        self.handles[sb.object_id] = sb
        return sb.object_id

    async def handle(self, sid):
        if sid not in self.handles:
            self.handles[sid] = await self.modal.Sandbox.from_id.aio(sid)
        return self.handles[sid]

    async def exec(self, sid, command, timeout=180):
        p = await (await self.handle(sid)).exec.aio(
            "bash", "-lc", command, timeout=timeout
        )
        stdout, stderr = await asyncio.gather(p.stdout.read.aio(), p.stderr.read.aio())
        await p.wait.aio()
        return Command(stdout, stderr, p.returncode)

    async def inventory(self):
        if self.app is None:
            self.app = await self.modal.App.lookup.aio(
                self.config["modal_app"], create_if_missing=False
            )
        return [
            {
                "id": s.object_id,
                "name": None,
                "status": "active",
                "owned_run": self.config["run_id"],
            }
            async for s in self.modal.Sandbox.list.aio(
                app_id=self.app.app_id, tags={"sandbox_bench": self.config["run_id"]}
            )
        ]

    async def absent(self, sid):
        return await (await self.handle(sid)).poll.aio() is not None

    async def delete(self, sid):
        await (await self.handle(sid)).terminate.aio()

    async def snapshot(self, sid, kind, name):
        sb = await self.handle(sid)
        if kind == "memory":
            snap = await sb._experimental_snapshot.aio()
            return {
                "id": snap.object_id,
                "kind": kind,
                "cleanup_policy": "provider_expiry",
                "expiry_expected_by": (
                    datetime.now(timezone.utc) + timedelta(days=7)
                ).isoformat(),
            }
        else:
            snap = await sb.snapshot_filesystem.aio(
                timeout=180, ttl=self.config["ttl_seconds"]
            )
        return {"id": snap.object_id, "kind": kind}

    async def _image_request(self, method, image_id):
        from modal._utils.async_utils import synchronizer
        from modal.client import _Client
        from modal_proto import api_pb2

        # The shared Modal client belongs to its SDK event loop, not ours.
        @synchronizer.create_blocking
        async def request():
            client = await _Client.from_env()
            return await getattr(client._stub, method)(
                getattr(api_pb2, method + "Request")(image_id=image_id)
            )

        return await request.aio()

    async def delete_snapshot(self, ref):
        if ref["kind"] == "memory":
            raise ProviderError(
                "Modal SDK exposes no memory snapshot deletion API; snapshot expires after seven days"
            )
        await self._image_request("ImageDelete", ref["id"])

    async def snapshot_absent(self, ref):
        if ref["kind"] == "memory":
            raise ProviderError(
                "Modal memory snapshot expiry requires manual verification"
            )
        from modal.exception import NotFoundError

        try:
            await self._image_request("ImageFromId", ref["id"])
            return False
        except NotFoundError:
            return True


class Blaxel(Provider):
    native_tools_build = True

    def __init__(self, config):
        super().__init__(config)
        os.environ["BL_SANDBOX_READ_RETRIES"] = "0"
        os.environ["BL_FS_PART_RETRIES"] = "0"
        from blaxel.core import SandboxInstance, Snapshot
        from blaxel.core.client.client import client

        self.Sandbox, self.Snapshot, self.client = SandboxInstance, Snapshot, client

    async def create(self, name, ref=None):
        if ref:
            snapshot = await self.Snapshot.get(ref["id"])
            await snapshot.fork(name)
        else:
            await self.Sandbox.create(
                {
                    "name": name,
                    "image": self.config.get("image") or "blaxel/py-app:latest",
                    "memory": self.config["memory_mb"],
                    "region": self.config["region"],
                    "ttl": str(self.config["ttl_seconds"]) + "s",
                    "labels": {"sandbox_bench": self.config["run_id"]},
                },
            )
        return name

    async def build_tools(self, name, install, archive):
        import tempfile
        from pathlib import Path

        from blaxel.core import ImageInstance

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tools.tar.gz"
            path.write_bytes(archive)
            image = (
                ImageInstance.from_registry("python:3.11-slim-bookworm")
                .run_commands(
                    "printf %s "
                    + shlex.quote(base64.b64encode(install.encode()).decode())
                    + " | base64 -d | bash"
                )
                .add_local_file(str(path), "/tmp/bench-tools.tar.gz")
                .run_commands(
                    "mkdir -p /opt/bench && tar xzf /tmp/bench-tools.tar.gz -C /opt/bench && rm /tmp/bench-tools.tar.gz"
                )
            )
            await image.build(name=name, memory=self.config["memory_mb"], timeout=1800)
        return name

    async def tools_snapshot(self, sid, name):
        sandbox = await self.Sandbox.get(sid)
        return {"kind": "image", "id": sandbox.spec.runtime.image, "image_name": sid}

    async def tools_image_metadata(self, name):
        from blaxel.core import ImageInstance

        page = await ImageInstance.list_async(q=name)
        async for image in page.auto_paging_iter():
            if image.metadata.name == name:
                return image.metadata
        return None

    async def start_service(self, sid, command, log_path):
        sb = await self.Sandbox.get(sid)
        process = await sb.process.exec(
            {
                "name": "bench-service-" + str(time.time_ns()),
                "command": "$(command -v sudo || true) bash -lc "
                + shlex.quote(
                    "mkdir -p " + shlex.quote(str(PurePosixPath(log_path).parent))
                    + " && exec " + command + " >> " + shlex.quote(log_path) + " 2>&1"
                ),
                "wait_for_completion": False,
                "keep_alive": True,
                "timeout": self.config["ttl_seconds"],
            }
        )
        return int(process.pid)

    async def exec(self, sid, command, timeout=180):
        sb = await self.Sandbox.get(sid)
        # Explicitly forward workspace authentication using the supported SDK.
        # Do not replace its client with a custom unauthenticated HTTP session.
        p = await sb.process.exec(
            {
                "name": "bench-" + str(time.time_ns()),
                "command": command,
                "wait_for_completion": True,
                "timeout": timeout,
                "keep_alive": False,
            }
        )
        return Command(p.stdout or "", p.stderr or "", p.exit_code)

    async def inventory(self):
        page = await self.Sandbox.list()
        return [
            {"id": s.metadata.name, "name": s.metadata.name, "status": str(s.status)}
            async for s in page.auto_paging_iter()
        ]

    async def absent(self, sid):
        r = await self.client.get_async_httpx_client().get(
            "/sandboxes/" + quote(sid, safe=""), headers={"Cache-Control": "no-cache"}
        )
        if r.status_code == 404:
            return True
        r.raise_for_status()
        return r.json().get("status") == "TERMINATED"

    async def delete(self, sid):
        await self.Sandbox.delete(sid)

    async def snapshot(self, sid, kind, name):
        sb = await self.Sandbox.get(sid)
        snap = await sb.snapshots.create(name)
        deadline = time.monotonic() + 180
        while str(snap.status).lower() != "ready":
            if (
                str(snap.status).lower() in ("failed", "error")
                or time.monotonic() > deadline
            ):
                raise ProviderError("Snapshot did not become ready")
            await asyncio.sleep(1)
            snap = await self.Snapshot.get(snap.id)
        return {"id": snap.id, "kind": "memory"}

    async def delete_snapshot(self, ref):
        if ref["kind"] == "image":
            metadata = await self.tools_image_metadata(ref["image_name"])
            if metadata is None:
                return
            r = await self.client.get_async_httpx_client().delete(
                "/images/"
                + quote(metadata.resource_type, safe="")
                + "/"
                + quote(metadata.name, safe="")
            )
            if r.status_code != 404:
                r.raise_for_status()
            return
        await self.Snapshot.delete(ref["id"])

    async def snapshot_absent(self, ref):
        if ref["kind"] == "image":
            return await self.tools_image_metadata(ref["image_name"]) is None
        r = await self.client.get_async_httpx_client().get(
            "/snapshots/" + quote(ref["id"], safe="")
        )
        if r.status_code != 404:
            r.raise_for_status()
        return r.status_code == 404


class Boat(Provider):
    resume_memory = False
    control_concurrency = 16
    control_requests_per_second = 16

    def __init__(self, config):
        super().__init__(config)
        self.http = httpx.AsyncClient(
            base_url="https://boat.dev/api/v1",
            timeout=180,
            headers={
                "Authorization": "Bearer " + os.environ["BOAT_API_KEY"],
                "X-Boat-Org": os.environ["BOAT_ORG"],
            },
        )

    async def request(self, method, path, body=None):
        headers = (
            {"X-Ascii-Confirm-Delete": path.rsplit("/", 1)[-1]}
            if method == "DELETE"
            else {}
        )
        r = await self.http.request(method, path, json=body, headers=headers)
        if r.is_error:
            raise ProviderError(r.text[:2000], r.status_code)
        return r.json() if r.content else {}

    async def create(self, name, ref=None):
        body = {
            "type": self.config["machine_type"],
            "ttlSeconds": self.config["ttl_seconds"],
            "noEnv": True,
            "monitoring": True,
            "snapshots": True,
            "name": name,
            "org": os.environ["BOAT_ORG"],
        }
        if self.config.get("image"):
            body["from"] = self.config["image"]
        path = (
            "/sandboxes/" + quote(ref["id"], safe="") + "/fork" if ref else "/sandboxes"
        )
        value = await self.request("POST", path, body)
        return value["sandbox"]["id"]

    async def tools_snapshot(self, sid, name):
        listing = await self.request("GET", "/named-snapshots")
        if listing["allowance"]["free"] < 1:
            raise ProviderError(
                "No free Boat named snapshot allowance; preparation held"
            )
        await self.pause(sid)
        await self.request("POST", "/named-snapshots", {"sandboxId": sid, "name": name})
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            data = await self.request("GET", "/named-snapshots/" + quote(name, safe=""))
            status = data["snapshot"]["status"]
            if status == "ready":
                return {"id": name, "kind": "tools_image"}
            if status == "failed":
                raise ProviderError("Prepared Boat image failed")
            await asyncio.sleep(1)
        raise TimeoutError("Prepared Boat image did not become ready")

    async def exec(self, sid, command, timeout=180):
        r = await self.request(
            "POST",
            "/sandboxes/" + sid + "/commands",
            {
                "command": command,
                "timeoutSeconds": min(600, int(timeout)),
                "detached": False,
            },
        )
        return Command(r.get("stdout", ""), r.get("stderr", ""), r.get("exitCode", 1))

    async def inventory(self):
        r = await self.request("GET", "/sandboxes")
        return [
            {"id": s["id"], "name": s.get("name"), "status": s.get("state")}
            for s in r["sandboxes"]
        ]

    async def absent(self, sid):
        try:
            await self.request("GET", "/sandboxes/" + sid)
            return False
        except ProviderError as exc:
            if exc.status_code in (404, 410):
                return True
            raise

    async def delete(self, sid):
        await self.request("DELETE", "/sandboxes/" + sid)

    async def pause(self, sid):
        await self.request("POST", "/sandboxes/" + sid + "/stop", {})
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            value = await self.request("GET", "/sandboxes/" + sid)
            if value["sandbox"]["state"] == "archived":
                return
            await asyncio.sleep(1)
        raise TimeoutError("Boat stop did not reach archived")

    async def resume(self, sid):
        value = await self.request(
            "POST",
            "/sandboxes/" + sid + "/resume",
            {
                "type": self.config["machine_type"],
                "ttlSeconds": self.config["ttl_seconds"],
                "noEnv": True,
            },
        )
        return value["sandbox"]["id"]

    async def snapshot(self, sid, kind, name):
        await self.pause(sid)
        return {"id": sid, "kind": "disk", "retains_source": True}

    async def delete_snapshot(self, ref):
        if ref["kind"] == "tools_image":
            await self.request(
                "DELETE", "/named-snapshots/" + quote(ref["id"], safe="")
            )
            return
        # Boat's unnamed disk fork source is itself an owned VM.

    async def snapshot_absent(self, ref):
        if ref["kind"] == "tools_image":
            data = await self.request("GET", "/named-snapshots")
            return all(s["name"] != ref["id"] for s in data["snapshots"])
        return await self.absent(ref["id"])

    async def close(self):
        await self.http.aclose()


class Exe(Provider):
    control_concurrency = 8
    control_requests_per_second = 2.5
    cleanup_concurrency = 5

    def __init__(self, config):
        super().__init__(config)
        self.http = httpx.AsyncClient(
            timeout=660,
            headers={"Authorization": "Bearer " + os.environ["EXE_API_KEY"]},
        )

    async def api(self, command, *, ndjson=False):
        import json

        r = await self.http.post(
            "https://exe.dev/exec",
            content=command,
            headers={"Accept": "application/x-ndjson"} if ndjson else None,
        )
        if r.is_error:
            raise ProviderError(
                r.text[:2000], r.status_code, retry_after=r.headers.get("Retry-After")
            )
        try:
            result = r.json()
        except json.JSONDecodeError:
            result = None  # Guest command output is a stream of JSON objects.
        if isinstance(result, dict) and result.get("error"):
            raise ProviderError(str(result["error"]))
        return r.text

    async def create(self, name, ref=None):
        ref = ref or self.config.get("prepared_ref")
        shape = f" --cpu={self.config['cpus']} --memory={self.config['memory_mb']}MB"
        command = (
            f"cp {shlex.quote(ref['id'])} {name} --standalone"
            if ref
            else f"new --standalone --name={name} --no-email"
        )
        await self.api(command + shape)
        return name

    async def exec(self, sid, command, timeout=180):
        import json

        text = await self.api(
            "ssh " + shlex.quote(sid) + " " + shlex.quote(command), ndjson=True
        )
        stdout, stderr, code = "", "", None
        for line in text.splitlines():
            if not line.strip():
                continue  # exe.dev sends blank keepalive lines during long commands.
            row = json.loads(line)
            stdout += base64.b64decode(row.get("stdout", "")).decode(errors="replace")
            stderr += base64.b64decode(row.get("stderr", "")).decode(errors="replace")
            if "exit_code" in row:
                code = row["exit_code"]
            if "error" in row:
                raise ProviderError(str(row["error"]))
        if code is None:
            raise ProviderError("Command response has no exit code; outcome unknown")
        return Command(stdout, stderr, code)

    async def inventory(self):
        import json

        return [
            {"id": s["vm_name"], "name": s["vm_name"], "status": s["status"]}
            for s in json.loads(await self.api("ls"))["vms"]
        ]

    async def absent(self, sid):
        return not any(x["id"] == sid for x in await self.inventory())

    async def absent_many(self, ids):
        present = {vm["id"] for vm in await self.inventory()}
        return set(ids) - present

    async def delete(self, sid):
        await self.api("rm " + shlex.quote(sid))

    async def pause(self, sid):
        await self.api("pause " + shlex.quote(sid))

    async def resume(self, sid):
        await self.api("resume " + shlex.quote(sid))
        return sid

    async def snapshot(self, sid, kind, name):
        # cp copies disk blocks, so flush dirty guest pages before freezing them.
        result = await self.exec(sid, "sync")
        if result.exit_code != 0:
            raise ProviderError(
                "Guest filesystem flush failed: " + result.stderr[-1000:]
            )
        await self.pause(sid)
        return {"id": sid, "kind": "disk", "retains_source": True}

    async def delete_snapshot(self, ref):
        pass

    async def snapshot_absent(self, ref):
        return await self.absent(ref["id"])

    async def close(self):
        await self.http.aclose()


class Beam(Provider):
    def __init__(self, config):
        super().__init__(config)
        from beam import VM
        from beta9.config import ConfigContext

        self.VM = VM
        self.context = ConfigContext(
            token=os.environ["BEAM_API_KEY"],
            gateway_host="gateway.beam.cloud",
            gateway_port=443,
            api_url="https://app.beam.cloud",
        )

    async def prepare(self):
        if not self.config.get("image"):

            def build():
                from beam import Image
                from beta9.abstractions.vm import DEFAULT_VM_BASE_IMAGE, prepare_image

                vm = self.vm("image-builder")
                image = Image(base_image=DEFAULT_VM_BASE_IMAGE)
                image.ignore_python = True
                result = prepare_image(image, vm._service, False).build()
                if not result.success:
                    raise ProviderError(result.error or "Beam VM image build failed")
                return result.image_id

            self.config["image"] = await asyncio.to_thread(build)
        return {
            "image": self.config["image"],
            "ownership": "cached provider image; not a measured sandbox",
        }

    def vm(self, sid):
        if sid not in self.handles:
            self.handles[sid] = self.VM(sid, context=self.context)
        return self.handles[sid]

    def request(self, vm, method, path="", body=None):
        http = vm._vm_http or vm._service.http
        r = http.request(
            method,
            "/api/v1/vm/{ws}" + path,
            timeout=180,
            **({"json": body} if body is not None else {}),
        )
        if not r.ok:
            raise ProviderError(r.text[:2000], r.status_code)
        return r.json() if r.content else {}

    async def create(self, name, ref=None):
        ref = ref or self.config.get("prepared_ref")
        import uuid

        vm = self.vm(name)
        body = {
            "name": name,
            "request_id": str(uuid.uuid4()),
            "spec": {
                "cpu": self.config["cpus"] * 1000,
                "memory": self.config["memory_mb"],
                "disk_size": str(self.config["disk_mb"] * 1024 * 1024),
                "desktop": True,
                "ssh": False,
                "idle_timeout": self.config["ttl_seconds"],
                "auto_resume": False,
            },
            "metadata": {"sandbox_bench": self.config["run_id"]},
        }
        if ref:
            body["snapshot"] = ref["id"]
        elif self.config.get("image"):
            body["spec"]["image_id"] = self.config["image"]
        else:
            raise ValueError("Beam image preparation must finish before VM dispatch")
        data = await asyncio.to_thread(self.request, vm, "POST", "", body)
        vm._set(data)
        self.handles[vm.info["id"]] = vm
        return vm.info["id"]

    async def exec(self, sid, command, timeout=180):
        def run():
            import uuid

            from beta9.channel import request_metadata, rpc_timeout
            from beta9.clients.pod import (
                PodSandboxConnectRequest,
                PodSandboxExecRequest,
                PodSandboxStatusRequest,
                PodSandboxStderrRequest,
                PodSandboxStdoutRequest,
                PodServiceStub,
            )

            vm = self.vm(sid)
            vm._set(self.request(vm, "GET", vm._path()))
            if vm.info.get("status") == "error":
                error = vm.info.get("error") or "Beam VM is in an error state"
                capacity = (
                    "concurrency_limit_reached" in error
                    or "quota exceeded" in error.lower()
                )
                raise ProviderError(
                    error,
                    terminal=True,
                    domain="provider_capacity" if capacity else "provider",
                )
            if not vm.info.get("container_id"):
                raise ProviderError(
                    "Beam VM not scheduled; status=" + str(vm.info.get("status"))
                )
            cid = vm.info["container_id"]
            stub = PodServiceStub(vm._service.channel)

            def rpc(method, arg, deadline=30):
                token = request_metadata.set(
                    (("x-beta9-request-id", str(uuid.uuid4())),)
                )
                try:
                    with rpc_timeout(min(deadline, timeout + 10)):
                        result = getattr(stub, method)(arg)
                    if not result.ok:
                        raise ProviderError(result.error_msg)
                    return result
                finally:
                    request_metadata.reset(token)

            rpc("sandbox_connect", PodSandboxConnectRequest(container_id=cid))
            deadline = time.monotonic() + timeout
            r = rpc(
                "sandbox_exec",
                PodSandboxExecRequest(
                    container_id=cid,
                    command="bash -lc " + shlex.quote(command),
                    wait=True,
                ),
                deadline=timeout + 10,
            )
            if not r.done:
                observations = []
                while time.monotonic() < deadline:
                    sent = time.monotonic()
                    status = rpc(
                        "sandbox_status",
                        PodSandboxStatusRequest(container_id=cid, pid=r.pid),
                    )
                    observations.append(
                        {
                            "sent": sent,
                            "received": time.monotonic(),
                            "exit_code": status.exit_code,
                        }
                    )
                    if status.exit_code >= 0:
                        out = rpc(
                            "sandbox_stdout",
                            PodSandboxStdoutRequest(container_id=cid, pid=r.pid),
                        )
                        err = rpc(
                            "sandbox_stderr",
                            PodSandboxStderrRequest(container_id=cid, pid=r.pid),
                        )
                        return Command(
                            r.stdout + out.stdout,
                            r.stderr + err.stderr,
                            status.exit_code,
                            {
                                "mode": "native wait then same-PID observation",
                                "pid": r.pid,
                                "poll_interval_s": 0.1,
                                "polls": observations,
                            },
                        )
                    time.sleep(min(0.1, max(0, deadline - time.monotonic())))
                raise TimeoutError("Beam process did not finish; command not replayed")
            return Command(
                r.stdout, r.stderr, r.exit_code, {"mode": "native wait", "polls": []}
            )

        return await asyncio.to_thread(run)

    async def inventory(self):
        data = await asyncio.to_thread(self.VM.list, context=self.context, all=True)
        return [
            {"id": s["id"], "name": s.get("name"), "status": s.get("status")}
            for s in data
        ]

    async def absent(self, sid):
        try:
            await asyncio.to_thread(
                self.request, self.vm(sid), "GET", "/" + quote(sid, safe="")
            )
            return False
        except ProviderError as exc:
            if exc.status_code == 404:
                return True
            raise

    async def delete(self, sid):
        await asyncio.to_thread(
            self.request, self.vm(sid), "DELETE", "/" + quote(sid, safe="")
        )

    async def pause(self, sid):
        vm = self.vm(sid)
        await asyncio.to_thread(
            self.request, vm, "POST", "/" + quote(sid, safe="") + "/pause", {}
        )
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            value = await asyncio.to_thread(
                self.request, vm, "GET", "/" + quote(sid, safe="")
            )
            if value["status"] == "paused":
                return
            await asyncio.sleep(1)
        raise TimeoutError("Beam pause did not become ready")

    async def resume(self, sid):
        await asyncio.to_thread(
            self.request, self.vm(sid), "POST", "/" + quote(sid, safe="") + "/start", {}
        )
        return sid

    async def snapshot(self, sid, kind, name):
        value = await asyncio.to_thread(
            self.request,
            self.vm(sid),
            "POST",
            "/" + quote(sid, safe="") + "/snapshot",
            {"name": "sb-" + name},
        )
        return {"id": value["id"], "kind": "disk"}

    async def delete_snapshot(self, ref):
        await asyncio.to_thread(
            self.request,
            self.vm(ref["id"]),
            "DELETE",
            "/artifacts/snapshot/" + quote(ref["id"], safe=""),
        )

    async def snapshot_absent(self, ref):
        values = await asyncio.to_thread(
            self.request, self.vm(ref["id"]), "GET", "/artifacts/snapshot"
        )
        return not any(x["id"] == ref["id"] for x in values)

    async def close(self):
        for vm in {id(v): v for v in self.handles.values()}.values():
            vm.close()


class Vercel(Provider):
    # Playwright 1.58.0 does not support the Ubuntu 26.04 universal image.
    tools_install = INSTALL.replace("playwright==1.58.0", "playwright==1.61.0")
    release_snapshot_source = True
    resume_memory = False

    def __init__(self, config):
        super().__init__(config)
        from vercel.sandbox import SandboxClient, SandboxCredentials, SandboxServiceOptions

        async def credentials():
            return SandboxCredentials(
                token=os.environ["VERCEL_TOKEN"],
                team_id=os.environ["VERCEL_TEAM_ID"],
                project_id=os.environ["VERCEL_PROJECT_ID"],
            )

        self.client = SandboxClient.create(
            options=SandboxServiceOptions(
                credentials_factory=credentials,
                request_timeout=timedelta(seconds=180),
            )
        )

    async def create(self, name, ref=None):
        from vercel.sandbox import SandboxResources, SnapshotSource

        if self.config["memory_mb"] != self.config["cpus"] * 2048:
            raise ValueError("Vercel allocates 2048 MiB RAM per vCPU")
        ref = ref or self.config.get("prepared_ref")
        box = await self.client.create_sandbox(
            name=name,
            image=None if ref else (self.config.get("image") or "vercel/sandbox/universal"),
            source=SnapshotSource(snapshot_id=ref["id"]) if ref else None,
            resources=SandboxResources(vcpus=self.config["cpus"]),
            execution_time_limit=self.config["ttl_seconds"],
            persistent="resume" in self.config["lifecycles"],
            region=self.config["region"],
            tags={"sandbox_bench": self.config["run_id"]},
        )
        self.handles[box.name] = box
        return box.name

    async def handle(self, sid):
        if sid not in self.handles:
            self.handles[sid] = await self.client.get_sandbox(name=sid)
        return self.handles[sid]

    async def exec(self, sid, command, timeout=180):
        box = await self.handle(sid)
        # Exact-session calls cannot silently resume a stopped sandbox.
        runtime = box.current_session
        if runtime is None:
            raise ProviderError("Vercel sandbox has no running session", terminal=True)
        result = await runtime.run_command(
            "bash", ["-lc", command], sudo=True,
            capture_output=True, kill_after=timeout,
        )
        return Command(
            result.stdout.decode("utf-8", errors="replace"),
            result.stderr.decode("utf-8", errors="replace"),
            result.returncode,
            {"mode": "native blocking command", "session_id": runtime.id},
        )

    async def inventory(self):
        from vercel.sandbox import SandboxQueryByName

        return [
            {"id": box.name, "name": box.name, "status": str(box.status)}
            async for box in self.client.query_sandboxes(
                query=SandboxQueryByName(name_prefix="sb-" + self.config["run_id"])
            )
        ]

    async def absent(self, sid):
        from vercel.sandbox import SandboxApiError

        try:
            await self.client.get_sandbox(name=sid)
            return False
        except SandboxApiError as exc:
            if exc.status_code == 404:
                return True
            raise

    async def delete(self, sid):
        box = await self.handle(sid)
        snapshots = [s.id for s in await box.list_snapshots()]
        await box.destroy(delete_orphan_snapshots=True)
        return {"snapshot_ids": snapshots}

    async def pause(self, sid):
        from vercel.sandbox import SandboxStatus

        box = await self.handle(sid)
        session_id = box.current_session_id
        await box.stop()
        box = await self.client.get_sandbox(name=sid)
        self.handles[sid] = box
        if box.status != SandboxStatus.STOPPED or not box.current_snapshot_id:
            raise ProviderError("Vercel stop did not confirm a saved filesystem snapshot")
        snapshot = await self.client.get_snapshot(snapshot_id=box.current_snapshot_id)
        if snapshot.status != "created":
            raise ProviderError("Vercel stop snapshot is not ready: " + str(snapshot.status))
        return {"session_id": session_id, "snapshot": {
            "id": snapshot.id, "kind": "disk", "source_id": sid, "role": "resume"
        }}

    async def resume(self, sid):
        previous = (await self.handle(sid)).current_session_id
        box = await self.client.resume_sandbox(name=sid)
        self.handles[box.name] = box
        if box.name != sid or box.current_session_id == previous:
            raise ProviderError("Vercel resume did not return a new session for the same sandbox")
        return box.name

    async def snapshot(self, sid, kind, name):
        if kind != "disk":
            raise ValueError("Vercel adapter supports filesystem snapshots only")
        snap = await (await self.handle(sid)).snapshot(expiration=86400)
        return {"id": snap.id, "kind": "disk"}

    async def delete_snapshot(self, ref):
        await (await self.client.get_snapshot(snapshot_id=ref["id"])).delete()

    async def snapshot_absent(self, ref):
        from vercel.sandbox import SandboxApiError

        try:
            snapshot = await self.client.get_snapshot(snapshot_id=ref["id"])
            # Deleted snapshots remain readable as tombstones in Vercel's API.
            return snapshot.status == "deleted"
        except SandboxApiError as exc:
            if exc.status_code == 404:
                return True
            raise

    async def close(self):
        await self.client.aclose()


PROVIDERS = {
    "tensorlake": Tensorlake,
    "modal": Modal,
    "boat": Boat,
    "blaxel": Blaxel,
    "beam": Beam,
    "exe": Exe,
    "vercel": Vercel,
}
