"""Round inputs, remote job lifetime, score comparison and indexed VCF diagnostics."""
import asyncio
import gzip
import hashlib
import os
import re
import tempfile
import time
from functools import partial
from itertools import groupby
from pathlib import Path
from typing import NamedTuple
from urllib.parse import parse_qsl, urlsplit
from uuid import uuid4

import bittensor as bt
from compute_horde_sdk.v1 import (
    ComputeHordeClient, ComputeHordeJobSpec, ExecutorClass, HTTPInputVolume, HTTPOutputVolume,
)

from utils.path_utils import safe_round_dir_name
from utils.reference_inventory import MINER_DATA_FILES
from . import _common
from ._chsdk_scoring import active_score_comparison
from ._chsdk_storage import Store, StorageConfigurationError

_background = set()
ROUND_CACHE_TTL_SECONDS = 2 * 60 * 60
REFERENCE_CACHE_TTL_SECONDS = 7 * 24 * 60 * 60
REPORT_TIMEOUT_SECONDS = 10


def background(coro):
    task = asyncio.create_task(coro)
    _background.add(task)
    task.add_done_callback(_background.discard)
    return task


class Unavailable(Exception):
    """The remote comparison could not be completed."""


def local_fraction() -> float:
    try:
        fraction = float(os.getenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", "1"))
        if 0 <= fraction <= 1:
            return fraction
    except ValueError:
        pass
    raise ValueError("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION must be a number between 0 and 1")


def resource(url):
    try:
        parsed = urlsplit(url)
        # Preserve object selectors such as S3 versionId during metadata refresh.
        signing = {"signature", "expires", "awsaccesskeyid", "x-amz-algorithm", "x-amz-credential",
                   "x-amz-date", "x-amz-expires", "x-amz-signedheaders", "x-amz-signature",
                   "x-amz-security-token"}
        query = [(k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True) if k.lower() not in signing]
        return parsed.scheme, parsed.netloc, parsed.path, query
    except ValueError:
        return "", "", "", []


class ComparisonRound:
    def __init__(self, round_id, base_dir):
        self.round_id = round_id
        self.base_dir = base_dir
        self.local_fraction = local_fraction()
        self.prefix = f"chsdk/{safe_round_dir_name(round_id)}/{uuid4().hex}"
        self.bam = None
        self.urls = {}
        self.bam_identity = None
        self.candidates = ()
        self.built_index = False
        self.store_task = self.index_task = self.index_key = None
        self.generation = self.close_task = None
        self.closed = False
        self.users = set()
        self.pending_cleanup = set()
        self.index_lease_end = 0.0

    @property
    def remote_primary(self):
        return self.local_fraction < 1

    def refresh_sources(self, *bam_candidates):
        self.candidates = tuple(u for u in bam_candidates if isinstance(u, str))
        # A previous process's cache has no observed URL to give CH. Refresh
        # once, then reuse the download while the same source remains available.
        previous = self.urls.get("round.bam")
        if self.remote_primary and not (previous and any(resource(u) == resource(previous) for u in self.candidates)):
            bam_path = self.base_dir / "output" / "scoring" / safe_round_dir_name(self.round_id) / "round.bam"
            bam_path.unlink(missing_ok=True)
        self.built_index = False
        self.urls.pop("round.bam.bai", None)

    def record_source(self, path, url):
        # Never guess which backend populated a pre-existing cache. A retry
        # within this preparation can renew the SAME observed object's signature.
        if path.name == "round.bam":
            self.bam = path
            try:
                stat = path.stat()
            except OSError:
                self.urls[path.name] = None
                return
            identity = stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns
            previous = self.urls.get(path.name)
            if not url and self.bam_identity == identity and previous:
                url = next((u for u in self.candidates if resource(u) == resource(previous)), None)
            self.bam_identity = identity
        self.urls[path.name] = url

    def record_built_index(self, bam):
        if not self.closed and bam == self.bam:
            self.urls.pop("round.bam.bai", None)
            try:
                self.built_index = bam.with_suffix(".bam.bai").is_file()
            except OSError as exc:
                self.built_index = False
                bt.logging.warning(f"CHSDK could not verify built index round={self.round_id}: {exc}")

    def bind(self, generation, reference, region, remaining):
        self.generation = generation
        self.reference = reference
        self.region = region
        self.deadline = None if remaining is None else time.monotonic() + remaining

    def round_volume(self, name, url):
        path = self.bam.with_name(name).relative_to(self.base_dir)
        return HTTPInputVolume(url=url, cache_key=path.as_posix(), cache_ttl_seconds=ROUND_CACHE_TTL_SECONDS)

    def inputs(self, spec, caller):
        def host_path(path):
            for volume in spec.volumes:
                if path.parent == Path(volume.destination):
                    return volume.source / path.name
            raise Unavailable("unknown caller mount")

        chrom = self.region.split(":")[0]
        expected = Path("datasets/reference") / chrom / f"{chrom}.fa"
        if (self.reference != self.base_dir / expected or host_path(caller.reference) != self.reference
                or host_path(caller.reads) != self.bam or caller.region != self.region):
            raise Unavailable("caller inputs differ from standard round inputs")
        refs = {Path(f["local"]): f["url"] for f in MINER_DATA_FILES}
        volumes = {}
        reference_files = [expected, expected.with_suffix(".fa.fai")]
        if caller.name == "GATK":
            reference_files.append(expected.with_suffix(".dict"))
        for path in reference_files:
            local = self.base_dir / path
            if path not in refs or not local.is_file() or local.resolve() != local:
                raise Unavailable("reference outside installer inventory or missing sidecar")
            volumes[f"/volume/reference/{path.name}"] = HTTPInputVolume(
                url=refs[path], cache_key=path.as_posix(), cache_ttl_seconds=REFERENCE_CACHE_TTL_SECONDS,
            )

        for name in ("round.bam", "round.bam.bai"):
            if not self.bam.with_name(name).is_file():
                raise Unavailable("missing round input " + name)
            if name.endswith(".bai") and self.built_index:
                continue
            url = self.urls.get(name)
            scheme, host, *_ = resource(url or "")
            if scheme not in ("https", "http") or not host:
                raise Unavailable("missing observed HTTP source for " + name)
            volumes[f"/volume/data/{name}"] = self.round_volume(name, url)

        output = host_path(caller.output)
        if output.parent != self.bam.parent or not re.fullmatch(r"miner_[a-zA-Z0-9_-]+\.vcf\.gz", output.name):
            raise Unavailable("unknown miner output")
        return volumes, output

    async def storage(self):
        if self.store_task is None:
            self.store_task = asyncio.create_task(asyncio.to_thread(Store))
        return await asyncio.shield(self.store_task)

    async def index_url(self, store, deadline):
        if self.index_task is None:
            self.index_key = f"{self.prefix}/round.bam.bai"
            self.index_task = asyncio.create_task(asyncio.to_thread(
                store.upload_index, self.index_key, self.bam.with_suffix(".bam.bai")))
        await asyncio.shield(self.index_task)
        return store.sign("get_object", self.index_key, deadline)

    async def retire(self):
        # A cancelled to_thread waiter cannot stop a PUT in progress.
        if self.index_task is not None:
            await asyncio.gather(self.index_task, return_exceptions=True)
            store = await self.storage()
            # The facilitator can still assign an ambiguously submitted job.
            # Keep its shared input usable for the life of its signed GET.
            delay = max(0, self.index_lease_end - time.monotonic())
            await delete_keys(store, [self.index_key], delay)
        elif self.store_task is not None:
            await asyncio.gather(self.store_task, return_exceptions=True)

    def close(self):
        if not self.closed:
            self.closed = True
            users = tuple(self.users)
            for task in users:
                task.cancel()

            async def finish():
                await asyncio.gather(*users, return_exceptions=True)
                await asyncio.gather(self.retire(), *self.pending_cleanup)
            self.close_task = background(finish())
        return self.close_task


async def delete_keys(store, keys, delay=0):
    if delay:
        await asyncio.sleep(delay)
    for key in keys:
        for attempt in range(2):
            try:
                await asyncio.to_thread(store.delete, key)
                break
            except Exception as exc:
                if attempt:
                    bt.logging.warning(f"CHSDK object cleanup failed key={key}: {type(exc).__name__}")


async def _execute(ctx, spec, caller, deadline, remote_keys, set_outcome):
    volumes, output = ctx.inputs(spec, caller)
    store = await ctx.storage()
    if ctx.built_index:
        url = await ctx.index_url(store, deadline)
        volumes["/volume/data/round.bam.bai"] = ctx.round_volume("round.bam.bai", url)
    signing_key, target = await asyncio.to_thread(remote_keys)
    with _common._live_lock:
        if ctx.closed or ctx.generation != _common._open_round:
            raise Unavailable("round closed")
    miner = caller.miner
    prefix = f"{ctx.prefix}/{miner}/{uuid4().hex}"
    files = {name: f"{prefix}/{name}" for name in (output.name, output.name + caller.index_suffix)}
    remaining = int(deadline - time.monotonic())
    if remaining < 3:
        set_outcome("timeout")
        raise TimeoutError()
    download_budget = max(1, remaining // 5)
    upload_budget = max(1, remaining // 10)
    job_spec = ComputeHordeJobSpec(
        executor_class=ExecutorClass.always_on__cpu__4c__8gb,
        job_namespace="SN107.0",
        docker_image=spec.docker_image, args=caller.worker_args, artifacts_dir="",
        input_volumes=volumes,
        output_volumes={f"/output/{n}": HTTPOutputVolume(http_method="PUT", url=store.sign("put_object", k, deadline))
                        for n, k in files.items()},
        download_time_limit_sec=download_budget, execution_time_limit_sec=remaining - download_budget - upload_budget,
        upload_time_limit_sec=upload_budget,
    )
    make_client = partial(ComputeHordeClient, hotkey=signing_key, compute_horde_validator_hotkey=target,
                          facilitator_url="https://facilitator.computehorde.io/")
    client = make_client()
    pending = set(files.values())
    terminal = False
    try:
        bt.logging.info(
            f"CHSDK remote {caller.name} submitting round={ctx.round_id} miner={miner} "
            f"attempt={spec.container_name} validator={target} budget_seconds={remaining}"
        )
        job = await client.create_job(job_spec)
        score_comparison = active_score_comparison.get()
        if score_comparison is not None:
            score_comparison.job = str(job.uuid) if job.uuid else None
        bt.logging.info(f"CHSDK remote {caller.name} submitted attempt={spec.container_name} job={job.uuid}")

        def log_status(remote_job, entry):
            bt.logging.info(f"CHSDK remote {caller.name} job={remote_job.uuid} status={entry.status.value}")

        await job.wait(status_callback=log_status)
        terminal = True
        succeeded = job.status.is_successful()
        set_outcome("succeeded" if succeeded else "failed")
        if not succeeded:
            bt.logging.warning(f"CHSDK remote {caller.name} job={job.uuid} status={job.status.value}")
            raise Unavailable("remote job " + job.status.value)
        if score_comparison is not None and score_comparison.job:
            # Scoring finishes on the validator loop after this client has closed.
            # Keep the original signer and dispatch any report on the CHSDK loop.
            score_comparison.report_mismatch = partial(
                _schedule_report, asyncio.get_running_loop(), make_client, score_comparison.job,
            )
        # Stage authoritative downloads on the output filesystem for atomic replacement.
        directory = tempfile.TemporaryDirectory(prefix="minos-chsdk-", dir=output.parent if ctx.remote_primary else None)
        error = None
        for name, key in files.items():
            try:
                if await asyncio.to_thread(store.retrieve, key, directory, name, deadline):
                    pending.remove(key)
                if score_comparison is not None and not ctx.remote_primary:
                    score_comparison.keep_file(Path(directory.name) / name, output)
                bt.logging.info(f"CHSDK remote {caller.name} job={job.uuid} retrieved={name}")
            except Exception as exc:
                bt.logging.warning(f"CHSDK remote {caller.name} job={job.uuid} retrieval failed for {name}: "
                                   f"{type(exc).__name__}")
                error = f"retrieving {name} failed ({type(exc).__name__})"
        if error is not None:
            directory.cleanup()
            raise Unavailable(error)
        verified = None
        if ctx.remote_primary:
            try:
                verified = await asyncio.to_thread(fingerprint, Path(directory.name) / output.name,
                                                   deadline, caller.index_suffix)
            except Exception:
                directory.cleanup()
                raise
        return directory, output, str(job.uuid), verified
    finally:
        if pending:
            cleanup = background(delete_keys(store, tuple(pending)))
            ctx.pending_cleanup.add(cleanup)
            cleanup.add_done_callback(ctx.pending_cleanup.discard)
            if not terminal:
                if ctx.built_index:
                    ctx.index_lease_end = max(ctx.index_lease_end, deadline + 1)
                # create_job may have been accepted even when it returned no UUID.
                # A PUT started before expiry can finish during its upload window.
                background(delete_keys(store, tuple(pending), max(1, deadline - time.monotonic() + upload_budget + 2)))
        background(_close_client(client))


async def _close_client(client):
    try:
        await asyncio.wait_for(client._client.aclose(), 3)
    except Exception as exc:
        bt.logging.warning(f"CHSDK client close failed: {type(exc).__name__}")


def _schedule_report(loop, make_client, job_uuid, details):
    async def send():
        client = None
        try:
            client = make_client()
            async with asyncio.timeout(REPORT_TIMEOUT_SECONDS):
                await client.report_external_cheated_job(job_uuid=job_uuid, details=details)
            bt.logging.info(f"CHSDK external report sent job={job_uuid}")
        except Exception as exc:
            bt.logging.warning(f"CHSDK external report failed job={job_uuid} error={type(exc).__name__}")
        finally:
            if client is not None:
                await _close_client(client)

    loop.call_soon_threadsafe(lambda: background(send()))


async def run_remote(ctx, spec, caller, deadline, remote_keys, record_job):
    started = time.monotonic()
    outcome = None

    def set_outcome(value):
        nonlocal outcome
        outcome = value

    budget = None
    try:
        if ctx is None or ctx.closed or deadline is None:
            raise Unavailable("round inputs unavailable")
        async with asyncio.timeout(deadline - time.monotonic()) as budget:
            result = await _execute(ctx, spec, caller, deadline, remote_keys, set_outcome)
        status = "ok"
    except (asyncio.CancelledError, Exception) as exc:
        result = None
        status = str(exc) if isinstance(exc, (Unavailable, StorageConfigurationError)) else type(exc).__name__
        bt.logging.info(f"CHSDK remote {caller.name} attempt={spec.container_name} stopped: {status}")
    finally:
        if outcome is None:
            outcome = "timeout" if budget is not None and budget.expired() else "error"
        record_job(outcome)
    return result, status, time.monotonic() - started


class Fingerprint(NamedTuple):
    header: bytes
    digest: bytes
    count: int


def fingerprint(path, deadline, index_suffix=".tbi"):
    """Verify indexed retrieval against a complete sequential read of this VCF."""
    import pysam

    # TBI's finest genomic bin is 16 KiB. Query occupied bins by position:
    # an index for different positions on the same chromosome can still
    # reproduce a whole-contig scan from the initial BGZF block.
    width = 1 << 14

    def window(row):
        chrom, pos, _ = row.split(b"\t", 2)
        return chrom.decode(), ((int(pos) - 1) // width) * width

    def update(digest, row):
        if time.monotonic() >= deadline:
            raise TimeoutError()
        digest.update(row.rstrip(b"\r\n") + b"\n")

    records, retrieved = hashlib.sha256(), hashlib.sha256()
    count = 0
    contigs = set()
    with gzip.open(path, "rb") as stream, pysam.TabixFile(str(path), index=str(path) + index_suffix) as indexed:
        for header in stream:
            if time.monotonic() >= deadline:
                raise TimeoutError()
            if header.startswith(b"#CHROM\t"):
                break
            if not header.startswith(b"##"):
                raise Unavailable("invalid VCF header")
        else:
            raise Unavailable("missing VCF columns")
        for (chrom, start), rows in groupby(stream, key=window):
            contigs.add(chrom)
            for row in rows:
                update(records, row)
                count += 1
            for row in indexed.fetch(chrom, start, start + width):
                # A deletion starting in the previous bin may overlap this one.
                if int(row.split("\t", 2)[1]) > start:
                    update(retrieved, row.encode())
        if contigs != set(indexed.contigs) or retrieved.digest() != records.digest():
            raise Unavailable("index disagrees with VCF")
    return Fingerprint(header.rstrip(b"\r\n"), records.digest(), count)


def install_remote(directory, output, index_suffix, keep_local):
    """Put the verified CH pair at the template's output path, retaining any local sample."""
    local = None
    index = Path(str(output) + index_suffix)
    if keep_local and output.is_file():
        try:
            local = tempfile.TemporaryDirectory(prefix="minos-chsdk-local-", dir=output.parent)
            for path in (output, index):
                if path.exists():
                    path.replace(Path(local.name) / path.name)
        except OSError as exc:
            bt.logging.warning(f"CHSDK could not preserve local sample: {type(exc).__name__}")
            if local:
                local.cleanup()
            local = None

    # A previous attempt may have used a different caller and index format.
    other_suffix = ".tbi" if index_suffix == ".csi" else ".csi"
    Path(str(output) + other_suffix).unlink(missing_ok=True)
    for path in (index, output):
        source = Path(directory.name) / path.name
        if local:
            # The comparison worker owns the download until diagnostics finish.
            staged = source.with_name(source.name + ".ready")
            staged.hardlink_to(source)
            source = staged
        source.replace(path)
    return local


def compare(directory, output, deadline, index_suffix=".tbi", verified_remote=None):
    """Release the download here unless a verified mismatch needs it for diagnostics."""
    mismatch = False
    try:
        local = fingerprint(output, deadline, index_suffix)
        remote = verified_remote or fingerprint(Path(directory.name) / output.name, deadline, index_suffix)
        mismatch = (local.header, local.digest) != (remote.header, remote.digest)
        if mismatch:
            return local, remote
    finally:
        if not mismatch:
            directory.cleanup()
