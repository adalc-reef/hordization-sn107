"""Local Compute Horde runner with a round-scoped caller comparison."""

import argparse
import asyncio
import codecs
import io
import locale
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from random import random

import bittensor as bt
from compute_horde_sdk.v1.local import (
    LocalDockerJobSpec,
    LocalBindVolume,
    LocalCleanupError,
    LocalCleanupTimeoutError,
    LocalDockerClient,
    LocalDockerJob,
    LocalJobResult,
    LocalJobStatus,
    LocalJobTimeoutError,
)

from . import _common, _chsdk_compare
from ._chsdk_callers import primary_caller
from ._chsdk_compare import ComparisonRound
from ._chsdk_scoring import active_score_comparison, start_score_comparison
from ._chsdk_diagnostics import Mismatch, record_summary

DEFAULT_CHSDK_VALIDATOR_HOTKEY = "5Hjbf5s2Cb4xuYGLKUGVEkwQrMpSMYvnatJxVenMnjodtEKi"


try:
    from prometheus_client import Counter

    REMOTE_JOBS = Counter("sn107_chsdk_remote_jobs_total", "Remote CHSDK job calls by outcome.", ["outcome"])
    for outcome in ("succeeded", "failed", "timeout", "error"):
        REMOTE_JOBS.labels(outcome)
except Exception:
    REMOTE_JOBS = None
    bt.logging.warning("Could not initialize CHSDK remote job metrics", exc_info=True)


def _record_remote_job(outcome):
    if REMOTE_JOBS is not None:
        try:
            REMOTE_JOBS.labels(outcome).inc()
        except Exception:
            bt.logging.warning("Could not count CHSDK remote job", exc_info=True)


def _remote_keys():
    """Use the validator's wallet options without changing its configuration code."""
    from bittensor_wallet import Wallet

    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, exit_on_error=False)
    parser.add_argument("--wallet.name", dest="name", default="default")
    parser.add_argument("--wallet.hotkey", dest="hotkey", default="default")
    parser.add_argument("--wallet.path", dest="path", default="~/.bittensor/wallets")
    options, _ = parser.parse_known_args()
    signing_key = Wallet(
        name=os.getenv("WALLET_NAME") or options.name,
        hotkey=os.getenv("WALLET_HOTKEY") or options.hotkey,
        path=options.path,
    ).hotkey
    target = os.getenv("CHSDK_VALIDATOR_HOTKEY") or DEFAULT_CHSDK_VALIDATOR_HOTKEY
    return signing_key, target


def parse_command(cmd: list[str]) -> LocalDockerJobSpec:
    """Parse only the Docker run options used by the validator, before IMAGE."""
    if cmd[:2] != ["docker", "run"]:
        raise ValueError("CHSDK runner expects docker run")
    values, volumes, env = {}, [], {}
    remove = False
    index = 2
    fields = {"--name": "container_name", "--cpus": "cpus", "--memory": "memory",
              "-u": "user", "--platform": "platform"}
    while index < len(cmd) and cmd[index].startswith("-"):
        token = cmd[index]
        index += 1
        if token == "--rm":
            remove = True
            continue
        option, equals, value = token.partition("=")
        if option not in {*fields, "-v", "-e"}:
            raise ValueError(f"Unsupported Docker option in CHSDK mode: {token}")
        if not equals:
            if index == len(cmd):
                raise ValueError(f"Missing value for {option}")
            value = cmd[index]
            index += 1
        if option == "-v":
            parts = value.split(":")
            if len(parts) not in (2, 3) or (len(parts) == 3 and parts[2] not in ("ro", "rw")):
                raise ValueError(f"Unsupported bind mount: {value}")
            if not parts[0].startswith("/"):
                raise ValueError(f"Bind source must be an absolute host path: {value}")
            volumes.append(LocalBindVolume(
                source=parts[0], destination=parts[1],
                read_only=len(parts) == 3 and parts[2] == "ro",
            ))
        elif option == "-e":
            key, separator, val = value.partition("=")
            if not separator or not key:
                raise ValueError("CHSDK mode requires explicit -e KEY=VALUE")
            env[key] = val
        else:
            values[fields[option]] = float(value) if option == "--cpus" else value
    if not remove or not values.get("container_name") or index == len(cmd):
        raise ValueError("CHSDK runner requires --rm, --name and an image")
    return LocalDockerJobSpec(
        docker_image=cmd[index], args=cmd[index + 1:], volumes=volumes, env=env, **values,
    )


class _Output:
    """Keep subprocess capture semantics; open stdout files receive raw bytes."""

    def __init__(self, kwargs):
        supported = {"capture_output", "stdout", "stderr", "text", "universal_newlines",
                     "encoding", "errors", "timeout", "check"}
        unknown = kwargs.keys() - supported
        if unknown:
            raise TypeError(f"Unsupported CHSDK subprocess kwargs: {sorted(unknown)}")
        stdout, stderr = kwargs.get("stdout"), kwargs.get("stderr")
        if kwargs.get("capture_output"):
            if stdout is not None or stderr is not None:
                raise ValueError("stdout/stderr cannot be used with capture_output")
            stdout = stderr = subprocess.PIPE
        if stderr not in (None, subprocess.PIPE):
            raise ValueError("CHSDK stderr supports PIPE or inheritance only")
        if ("text" in kwargs and "universal_newlines" in kwargs
                and bool(kwargs["text"]) != bool(kwargs["universal_newlines"])):
            raise ValueError("text and universal_newlines disagree")
        self.text = any(kwargs.get(k) for k in ("text", "universal_newlines", "encoding", "errors"))
        self.encoding = kwargs.get("encoding") or locale.getpreferredencoding(False)
        self.errors = kwargs.get("errors") or "strict"
        codecs.lookup(self.encoding)
        codecs.lookup_error(self.errors)
        self.capture_stderr = stderr == subprocess.PIPE
        self.sink = None
        if stdout != subprocess.PIPE:
            target = sys.stdout if stdout is None else stdout
            if not isinstance(target, (io.TextIOWrapper, io.BufferedIOBase, io.RawIOBase)):
                raise ValueError("CHSDK stdout supports PIPE, inheritance or an open file")
            target.flush()
            self.sink = target.buffer if isinstance(target, io.TextIOWrapper) else target

    def decode(self, value):
        if value is None or not self.text:
            return value
        return value.decode(self.encoding, self.errors).replace("\r\n", "\n").replace("\r", "\n")

    def completed(self, cmd, returncode, stdout, stderr, check) -> subprocess.CompletedProcess:
        if not self.capture_stderr and stderr:
            sys.stderr.buffer.write(stderr)
            sys.stderr.buffer.flush()
        process = subprocess.CompletedProcess(
            cmd, returncode, self.decode(stdout), self.decode(stderr) if self.capture_stderr else None,
        )
        if check:
            process.check_returncode()
        return process

    def timeout(self, cmd, timeout, partial: LocalJobResult | None) -> subprocess.TimeoutExpired:
        if partial is not None and not self.capture_stderr and partial.stderr:
            sys.stderr.buffer.write(partial.stderr)
            sys.stderr.buffer.flush()
        return subprocess.TimeoutExpired(
            cmd, timeout, output=partial.stdout if partial else None,
            stderr=partial.stderr if partial and self.capture_stderr else None,
        )


class _Runner:
    def __init__(self):
        self.client = LocalDockerClient(cleanup_timeout=30)
        self.jobs: dict[str, LocalDockerJob] = {}
        self.rounds: dict[int, ComparisonRound] = {}
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, name="minos-chsdk", daemon=True)
        self.thread.start()

    def call(self, coroutine):
        return asyncio.run_coroutine_threadsafe(coroutine, self.loop).result()

    async def run(self, cmd, spec, output, round_id, deadline, timeout, check,
                  bcftools_pipeline=None, builds_bam_index=None):
        with _common._live_lock:
            ctx = self.rounds.get(round_id) if round_id == _common._open_round else None
        try:
            caller = primary_caller(spec, bcftools_pipeline)
        except (ValueError, IndexError, KeyError) as exc:
            bt.logging.warning(f"CHSDK unavailable caller arguments attempt={spec.container_name}: {exc}")
            if ctx and ctx.remote_primary:
                raise _chsdk_compare.Unavailable("could not prepare CH caller") from exc
            caller = None
        if caller is None:
            local = await self.run_local(cmd, spec, output, round_id, deadline, timeout, check)
            if ctx and builds_bam_index is not None and local.returncode == 0:
                ctx.record_built_index(builds_bam_index)
            return local

        started = time.monotonic()
        deadlines = [d for d in (deadline, ctx.deadline if ctx else None) if d is not None]
        remote_deadline = min(deadlines, default=None)
        round_label = ctx.round_id if ctx else round_id
        fraction = ctx.local_fraction if ctx else 1
        remote_primary = ctx is not None and ctx.remote_primary
        run_locally = not remote_primary or (fraction > 0 and random() < fraction)
        bt.logging.info(
            f"CHSDK remote {caller.name} starting comparison round={round_label} "
            f"miner={caller.miner} attempt={spec.container_name} local_fraction={fraction} "
            f"score_source={'remote' if remote_primary else 'local'}"
        )
        scoring = active_score_comparison.get()
        if scoring is not None:
            scoring.caller, scoring.attempt = caller.name, spec.container_name
            scoring.remote_primary = remote_primary
        remote = asyncio.create_task(_chsdk_compare.run_remote(
            ctx, spec, caller, remote_deadline, _remote_keys, _record_remote_job,
        ))
        if ctx:
            ctx.users.add(remote)
            remote.add_done_callback(ctx.users.discard)
        local_status = "skipped"
        try:
            if run_locally:
                local = await self.run_local(cmd, spec, output, round_id, deadline, timeout, check)
                local_status = "ok" if local.returncode == 0 else f"exit {local.returncode}"
                if not remote_primary:
                    return local
        except Exception as exc:
            local_status = type(exc).__name__
            if not remote_primary:
                raise
        finally:
            remote_error = await self._finish_caller(
                remote, ctx, caller, spec.container_name, round_label, remote_deadline,
                local_status, time.monotonic() - started,
            )

        # Only the CH result controls template success when local runs are spot checks.
        return output.completed(cmd, 0 if remote_error is None else 1, b"" if output.sink is None else None,
                                (remote_error or "").encode(), check)

    @staticmethod
    async def _finish_caller(remote, ctx, caller, attempt, round_label, deadline, local_status, local_elapsed):
        """Install the selected output before running best-effort comparison and diagnostics."""
        scoring = active_score_comparison.get()
        try:
            result, remote_status, remote_elapsed = await remote
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            # A round can close before the remote task starts.
            result, remote_status, remote_elapsed = None, "round closed", 0.0

        if result is not None:
            download, path, job, verified = result
            if ctx.remote_primary:
                try:
                    with _common._live_lock:
                        if ctx.closed or _common._open_round != ctx.generation:
                            raise _common.RegistryClosed("round closed")
                    saved = _chsdk_compare.install_remote(download, path, caller.index_suffix, local_status == "ok")
                    if saved:
                        path = Path(saved.name) / path.name
                        if scoring is not None:
                            scoring.directory, scoring.query = saved, path
                    elif local_status == "ok":
                        local_status = "output unavailable"
                except (OSError, _common.RegistryClosed) as exc:
                    remote_status = f"installing CH output failed ({type(exc).__name__})"
                    download.cleanup()
                    result = None

        outcome = "unavailable"
        diagnostics = None
        if result is None:
            reason = remote_status
        elif local_status != "ok":
            download.cleanup()
            reason = "local caller skipped" if local_status == "skipped" else "local caller failed"
        else:
            try:
                comparison = asyncio.to_thread(_chsdk_compare.compare, download, path, deadline,
                                               caller.index_suffix, verified)
                fingerprints = await asyncio.wait_for(comparison, _common._remaining(deadline))
                if fingerprints is None:
                    outcome, reason = "match", "indexed VCF columns and records agree"
                else:
                    outcome, reason = "mismatch", "VCF columns or records differ"
                    diagnostics = Mismatch(job, caller.name, round_label, caller.miner, attempt)
            except Exception as exc:
                reason = str(exc) if isinstance(exc, _chsdk_compare.Unavailable) else type(exc).__name__

        if scoring is not None:
            if local_status == "skipped":
                scoring.local_reason = "local caller skipped"
            elif local_status != "ok":
                scoring.local_reason = f"local caller failed ({local_status})"
            scoring.vcf = outcome
            scoring.vcf_summary = record_summary(*fingerprints) if diagnostics else None
            scoring.report = diagnostics.report if diagnostics else None
            if result is None:
                scoring.remote_reason = remote_status
            elif ctx.remote_primary:
                scoring.remote_reason = "remote VCF scoring produced no valid score"
        location = (f" job={job} diagnostic_dir={diagnostics.directory} report={diagnostics.report}"
                    if diagnostics else "")
        bt.logging.info(
            f"{caller.name} VCF comparison round={round_label} miner={caller.miner} attempt={attempt} "
            f"local={local_status} local_seconds={local_elapsed:.3f} "
            f"remote={remote_status} remote_seconds={remote_elapsed:.3f} vcf_comparison={outcome} reason={reason}{location}"
        )
        if diagnostics:
            # The worker owns the download until copying and reporting finish.
            work = asyncio.to_thread(diagnostics.collect, download, path, caller.index_suffix, fingerprints, deadline)
            try:
                await asyncio.wait_for(asyncio.shield(work), _common._remaining(deadline))
            except (asyncio.CancelledError, Exception) as exc:
                bt.logging.info(f"CHSDK VCF diagnostic_error job={job} error={type(exc).__name__} "
                                f"preview_complete=false report_complete=false retained_so_far={diagnostics.retained}")

        return remote_status if result is None else None

    async def run_local(self, cmd, spec, output, round_id, deadline, timeout, check):
        name = spec.container_name
        with _common._live_lock:
            if round_id is not None and _common._open_round != round_id:
                raise _common.RegistryClosed(f"round {round_id} has ended; not starting {name}")
            if name in self.jobs:
                raise ValueError(f"CHSDK container name already registered: {name}")
            # prepare_job does no I/O. Both identity and cancellation exist before
            # the CHSDK can issue create/start requests on this same event loop.
            job = self.client.prepare_job(spec, stdout=output.sink)
            self.jobs[name] = job
            _common._live_containers.add(name)
            job.start()
        cleanup_confirmed = True
        try:
            try:
                result = await job.wait(timeout=_common._remaining(deadline))
            except LocalCleanupError as exc:
                cleanup_confirmed = False
                bt.logging.warning(f"CHSDK cleanup pending for {name}; retaining handle: {exc}")
                if (isinstance(exc, LocalCleanupTimeoutError)
                        or (exc.result is not None and exc.result.status == LocalJobStatus.TIMED_OUT)):
                    raise output.timeout(cmd, timeout, exc.result) from exc
                raise
            except LocalJobTimeoutError as exc:
                raise output.timeout(cmd, timeout, exc.result) from exc
            return output.completed(cmd, result.returncode, result.stdout, result.stderr, check)
        finally:
            with _common._live_lock:
                _common._live_containers.discard(name)
                if cleanup_confirmed and self.jobs.get(name) is job:
                    del self.jobs[name]

    async def stop(self, name: str, job: LocalDockerJob, deadline: float) -> bool:
        try:
            await job.stop(timeout=_common._remaining(deadline))
        except Exception as exc:  # cleanup must not mask the original failure
            bt.logging.warning(f"Could not reap CHSDK container {name}: {exc}")
            return False
        with _common._live_lock:
            if self.jobs.get(name) is job:
                del self.jobs[name]
        return True

    async def reap(self, name, deadline):
        with _common._live_lock:
            _common._live_containers.discard(name)
            job = self.jobs.get(name)
            if job is not None:
                job.request_stop()
        if job is not None and await self.stop(name, job, deadline):
            bt.logging.warning(f"Reaped orphaned CHSDK container {name}")

    async def reap_all(self, deadline, generation=None):
        with _common._live_lock:
            if generation is not None and _common._open_round not in (None, generation):
                # A watchdog queued on the validator's executor can arrive late.
                return 0
            ctx = self.rounds.pop(_common._open_round, None)
            _common._open_round = None
            _common._live_containers.clear()
            # Include unconfirmed removals from earlier cleanup attempts.
            snapshot = list(self.jobs.items())
            for _, job in snapshot:
                job.request_stop()
        cleanup = ctx.close() if ctx else None
        removed = sum(await asyncio.gather(
            *(self.stop(name, job, deadline) for name, job in snapshot)
        ))
        if cleanup:
            await asyncio.wait([cleanup], timeout=_common._remaining(deadline))
        if removed:
            bt.logging.warning(f"Reaped {removed} CHSDK container job(s)")
        return removed


_runner: _Runner | None = None
_runner_lock = threading.Lock()


def _get_runner() -> _Runner:
    global _runner
    with _runner_lock:
        if _runner is None:
            _runner = _Runner()
        return _runner


def bind_round(ctx, reference, region, remaining):
    runner = _get_runner()
    generation = _common._job_round.get()
    ctx.bind(generation, reference, region, remaining)
    with _common._live_lock:
        if generation == _common._open_round:
            runner.rounds[generation] = ctx


def finish_round(ctx):
    runner = _get_runner()

    async def finish():
        with _common._live_lock:
            runner.rounds.pop(ctx.generation, None)
            if _common._open_round == ctx.generation:
                _common._open_round = None
        await asyncio.wait([ctx.close()], timeout=_common.REAP_BUDGET_SECONDS)

    runner.call(finish())


def run_container(cmd: list[str], *, bcftools_pipeline=None, builds_bam_index=None, **kwargs) -> subprocess.CompletedProcess:
    timeout = kwargs.get("timeout")
    deadline = None if timeout is None else time.monotonic() + timeout
    output = _Output(kwargs)
    spec = parse_command(cmd)
    runner = _get_runner()
    try:
        return runner.call(runner.run(
            cmd, spec, output, _common._job_round.get(), deadline, timeout, kwargs.get("check", False),
            bcftools_pipeline, builds_bam_index,
        ))
    except (KeyboardInterrupt, SystemExit):
        # Interruption of the synchronous waiter does not cancel the CHSDK task.
        reap_container(spec.container_name)
        raise


def reap_container(name: str) -> None:
    if not name:
        return
    deadline = time.monotonic() + 30
    runner = _get_runner()
    runner.call(runner.reap(name, deadline))


def reap_live_containers(budget_seconds: float = 20) -> int:
    deadline = time.monotonic() + budget_seconds
    runner = _get_runner()
    return runner.call(runner.reap_all(deadline, _common._job_round.get()))
