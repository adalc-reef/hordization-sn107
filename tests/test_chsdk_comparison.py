"""Comparison contracts with a fake facilitator/engine and disposable round data."""
import asyncio
import gzip
import hashlib
import io
import json
import logging
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("compute_horde_sdk")
import pysam
from compute_horde_sdk.v1 import ComputeHordeJobStatus
from compute_horde_sdk.v1.local import LocalJobCancelledError
from templates import _chsdk, _chsdk_compare as comparison, _common, bcftools, deepvariant
from templates import _chsdk_diagnostics as diagnostics
from templates._chsdk_storage import Store
from tests.test_chsdk import Engine, runtime
from tests.test_chsdk_gatk_docker import inputs
from tests.test_file_utils import CannedServer
from utils.path_utils import safe_round_dir_name


def remote_counts():
    return {
        sample.labels["outcome"]: sample.value
        for sample in _chsdk.REMOTE_JOBS.collect()[0].samples
        if sample.name == "sn107_chsdk_remote_jobs_total"
    }


def vcf(path, gt="0/1", sample="sample", header="local", contig="chr20", position=10, csi=False, rows=None):
    text = path.with_suffix("")
    if rows is None:
        rows = [f"{contig}\t{position}\t.\tA\tC\t60\tPASS\t.\tGT\t{gt}"]
    text.write_text(f"##fileformat=VCFv4.2\n##source={header}\n"
                    "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t" + sample + "\n"
                    + "".join(record + "\n" for record in rows))
    pysam.tabix_compress(str(text), str(path), force=True)
    pysam.tabix_index(str(path), preset="vcf", force=True, csi=csi)


@pytest.fixture(autouse=True)
def mismatch_root(tmp_path, monkeypatch):
    root = tmp_path / "minos-chsdk-mismatches"
    monkeypatch.setattr(diagnostics, "ROOT", root)
    return root


def report_events(directory):
    return [json.loads(line) for line in (directory / "report.jsonl").read_text().splitlines()]


@pytest.mark.parametrize("value", ["-0.01", "1.01", "100", "nan", "inf", "", "bad"])
def test_invalid_local_fraction(monkeypatch, tmp_path, value):
    monkeypatch.setenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", value)
    with pytest.raises(ValueError, match="CHSDK_LOCAL_CROSS_VALIDATION_FRACTION"):
        comparison.ComparisonRound("round", tmp_path)


@pytest.mark.parametrize("source", ["primary", "backup", "built"])
def test_round_preparation_and_refresh(tmp_path, monkeypatch, source):
    from neurons import validator as validator_module

    monkeypatch.delenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", raising=False)
    ctx = comparison.ComparisonRound("test-round", tmp_path)
    assert ctx.local_fraction == 1
    bam = tmp_path / "platform" / "a.bam"
    ref = inputs(tmp_path, bam)
    routes = {"/reads": {"body": bam.read_bytes()}, "/truth": {"body": gzip.compress(b"chr20\t10\n")},
              "/truth-index": {"body": b"index"}}
    index_route = "/primary-index" if source == "primary" else "/different-backup-index"
    if source != "built":
        routes[index_route] = {"body": Path(str(bam) + ".bai").read_bytes()}
    server = CannedServer(routes)
    validator = object.__new__(validator_module.Validator)
    monkeypatch.setattr(validator_module, "BASE_DIR", tmp_path)
    monkeypatch.setenv("STORAGE_PRIMARY_BACKEND", "aws_s3")
    data = dict(region="chr20:1-100", bam_presigned_url=server.url("/missing-bam"),
                bam_presigned_url_backup=server.url("/reads"), bam_index_presigned_url=server.url("/primary-index"),
                bam_index_presigned_url_backup=server.url("/different-backup-index"),
                truth_vcf_presigned_url=server.url("/truth"), truth_vcf_index_presigned_url=server.url("/truth-index"))
    try:
        # A later preparation step fails. Retry with fresh links; keep the
        # BAM cache and the identity of its successful backup.
        assert validator._download_round_files(ctx.round_id, data, ctx) is None
        data["bam_presigned_url_backup"] += "?X-Amz-Signature=renewed"
        data["mutations_vcf_presigned_url"] = server.url("/truth")
        result = validator._download_round_files(ctx.round_id, data, ctx)
        assert result["ref_path"] == ref
        assert ctx.urls["round.bam"] == data["bam_presigned_url_backup"]
        assert server.hits.count(("GET", "/reads")) == 1
        assert ctx.built_index == (source == "built")
        if source != "built":
            assert ctx.urls["round.bam.bai"] == server.url(index_route)
        else:
            assert ctx.urls.get("round.bam.bai") is None
            with pysam.AlignmentFile(ctx.bam) as reads:
                assert reads.count("chr20") == 60
        fresh = comparison.ComparisonRound(ctx.round_id, tmp_path)
        assert validator._download_round_files(ctx.round_id, data, fresh)
        assert fresh.urls["round.bam"] is None

        monkeypatch.setenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", "0.5")
        data["bam_presigned_url_backup"] = server.url("/reads")
        restarted = comparison.ComparisonRound(ctx.round_id, tmp_path)
        assert validator._download_round_files(ctx.round_id, data, restarted)
        assert restarted.urls["round.bam"] == data["bam_presigned_url_backup"]
        assert validator._download_round_files(ctx.round_id, data, restarted)
        assert server.hits.count(("GET", "/reads")) == 2
    finally:
        server.close()


class Blob(io.BytesIO):
    def iter_chunks(self, size):
        yield self.read()


class MemoryStore(Store):
    def __init__(self):
        self.objects = {}
        self.events = []
        self.bucket = "test"
        self.client = self
        self.block_upload = threading.Event()
        self.block_upload.set()
        self.uploading = threading.Event()

    def upload_index(self, key, path):
        self.events.append(("upload", key))
        self.uploading.set()
        assert self.block_upload.wait(5)
        self.objects[key] = path.read_bytes()

    def delete(self, key):
        self.events.append(("delete", key))
        self.objects.pop(key, None)

    def get_object(self, Bucket, Key):
        self.events.append(("get", Key))
        return {"Body": Blob(self.objects[Key])}

    def sign(self, operation, key, deadline):
        return "https://storage.test/" + key


@pytest.fixture
def pair(runtime, tmp_path, monkeypatch, caplog, request):
    if hasattr(request, "param"):
        monkeypatch.setenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", request.param)
    else:
        monkeypatch.delenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", raising=False)
    runner, queued, _, launch, _ = runtime
    caplog.set_level(logging.WARNING)
    caplog.set_level(logging.INFO, logger="bittensor")
    ctx = comparison.ComparisonRound("round", tmp_path)
    bam = tmp_path / "output" / "scoring" / safe_round_dir_name(ctx.round_id) / "round.bam"
    ref = inputs(tmp_path, bam)
    ctx.record_source(bam, "https://platform.test/accepted")
    ctx.built_index = True
    region = "chr20:1-100"
    _common.begin_round()
    _chsdk.bind_round(ctx, ref, region, None)
    store = MemoryStore()
    monkeypatch.setattr(comparison, "Store", lambda: store)
    monkeypatch.setattr(_chsdk, "_remote_keys", lambda: ("signer", "target"))
    state = SimpleNamespace(specs=[], clients=[], report=AsyncMock(), status=ComputeHordeJobStatus.COMPLETED,
                            submitted=threading.Event(), stalled=None, bad_index=False, genotype="0/1", rows=None)
    outdir = tmp_path / "remote"
    outdir.mkdir()

    class Client:
        result = SimpleNamespace(stdout="worker output", stderr="")
        error = None

        def __init__(self, **kwargs):
            state.clients.append(self)
            self.settings = kwargs
            self.closed = False
            self._client = self

        async def aclose(self):
            self.closed = True

        async def report_external_cheated_job(self, job_uuid, details):
            assert not self.closed
            await state.report(job_uuid, details)

        async def create_job(self, spec):
            state.specs.append(spec)
            self.uuid = f"test-job-{len(state.specs)}"
            state.submitted.set()
            if state.stalled == "submission":
                await asyncio.sleep(60)
            for dest, vol in spec.output_volumes.items():
                key = vol.url.removeprefix("https://storage.test/")
                path = outdir / Path(dest).name
                if dest.endswith(".vcf.gz"):
                    vcf(path, gt=state.genotype, header="remote", csi=dest + ".csi" in spec.output_volumes,
                        rows=state.rows)
                    store.objects[key] = path.read_bytes()
                else:
                    store.objects[key] = b"invalid" if state.bad_index else path.read_bytes()
            return self

        @property
        def status(self):
            return state.status

        async def wait(self, status_callback):
            status_callback(self, SimpleNamespace(status=self.status))
            if state.stalled == "wait":
                await asyncio.sleep(60)

    monkeypatch.setattr(comparison, "ComputeHordeClient", Client)

    def call(miner="full_hotkey", timeout=15):
        output = ctx.bam.parent / f"miner_{miner}.vcf.gz"
        vcf(output)
        cmd = ["docker", "run", "--rm", "--name", _common.container_name("gatk"),
               "-v", f"{ctx.bam.parent}:/data/bams:ro", "-v", f"{ref.parent}:/data/reference:ro",
               "-v", f"{output.parent}:/data/output", "broadinstitute/gatk:4.5.0.0",
               "gatk", "--java-options", "-Xmx512m", "HaplotypeCaller", "-I", "/data/bams/round.bam",
               "-R", "/data/reference/chr20.fa", "-O", "/data/output/" + output.name, "-L", region]
        return launch(cmd, timeout=timeout)

    yield ctx, store, state, call
    _chsdk.finish_round(ctx)
    # Quiesce the deliberately abandoned fake facilitator's expiry sweeps.
    async def drain():
        for task in list(comparison._background):
            if task.get_loop() == runner.loop:
                task.cancel()
        await asyncio.sleep(0)
    runner.call(drain())


def test_concurrent_index_retries_and_per_file_deletion(pair, caplog, monkeypatch):
    ctx, store, state, call = pair
    store.block_upload.clear()
    entrants = []
    both_waiting = threading.Event()
    index_url = ctx.index_url

    async def enter(*args):
        entrants.append(asyncio.current_task())
        if len(entrants) == 2:
            both_waiting.set()
        return await index_url(*args)

    monkeypatch.setattr(ctx, "index_url", enter)
    first, second = call("one"), call("two")
    assert both_waiting.wait(2)
    assert store.uploading.wait(2)
    store.block_upload.set()
    assert [f.result(3).returncode for f in (first, second)] == [0, 0]
    assert call("one").result(3).returncode == 0
    assert len(state.specs) == 3
    keys = []
    for spec in state.specs:
        assert {mount: (vol.cache_key, vol.cache_ttl_seconds) for mount, vol in spec.input_volumes.items()} == {
            "/volume/data/round.bam": (f"output/scoring/{safe_round_dir_name(ctx.round_id)}/round.bam", 7200),
            "/volume/data/round.bam.bai": (f"output/scoring/{safe_round_dir_name(ctx.round_id)}/round.bam.bai", 7200),
            "/volume/reference/chr20.fa": ("datasets/reference/chr20/chr20.fa", 604800),
            "/volume/reference/chr20.fa.fai": ("datasets/reference/chr20/chr20.fa.fai", 604800),
            "/volume/reference/chr20.dict": ("datasets/reference/chr20/chr20.dict", 604800),
        }
        assert spec.input_volumes["/volume/data/round.bam.bai"].url.endswith(ctx.index_key)
        vcf_key, index_key = [vol.url.removeprefix("https://storage.test/") for vol in spec.output_volumes.values()]
        assert store.events.index(("delete", vcf_key)) < store.events.index(("get", index_key))
        keys.extend([vcf_key, index_key])
    assert len(set(keys)) == 6
    assert caplog.text.count("vcf_comparison=match") == 3
    assert list(store.objects) == [ctx.index_key]
    assert store.events.count(("upload", ctx.index_key)) == 1
    _chsdk.finish_round(ctx)
    _chsdk.finish_round(ctx)
    assert not store.objects
    assert store.events.count(("delete", ctx.index_key)) == 1


def test_downloaded_index_and_local_outcomes(pair, runtime, caplog):
    ctx, store, state, call = pair
    ctx.built_index = False
    ctx.urls["round.bam.bai"] = "https://platform.test/index/separate?Signature=secret"
    state.genotype = "1/1"
    local = call().result(2)
    assert local.returncode == 0 and local.stdout == b"stdout\r\n"
    info = [message for name, level, message in caplog.record_tuples
            if name == "bittensor" and level == logging.INFO]
    for event in ("starting comparison round=round", "submitting round=round", "submitted attempt=",
                  "job=test-job-1 status=completed",
                  "job=test-job-1 retrieved=miner_full_hotkey.vcf.gz.tbi"):
        assert any(event in message for message in info), event
    assert "vcf_comparison=mismatch" in caplog.text
    directory, = diagnostics.ROOT.iterdir()
    assert f"job=test-job-1 diagnostic_dir={directory} report={directory}/report.jsonl" in caplog.text
    assert "worker output" not in caplog.text and "Signature=secret" not in caplog.text
    index = state.specs[-1].input_volumes["/volume/data/round.bam.bai"]
    assert index.url == ctx.urls["round.bam.bai"]
    assert index.cache_key == f"output/scoring/{safe_round_dir_name(ctx.round_id)}/round.bam.bai"
    assert index.cache_ttl_seconds == 7200
    assert not any(op == "upload" for op, _ in store.events)
    state.status = ComputeHordeJobStatus.REJECTED
    assert call().result(2).returncode == 0
    assert any("stopped: remote job rejected" in message for name, level, message in caplog.record_tuples
               if name == "bittensor" and level == logging.INFO)
    assert "vcf_comparison=unavailable reason=remote job rejected" in caplog.text
    state.status = ComputeHordeJobStatus.COMPLETED
    runtime[1].append(Engine(returncode=23))
    assert call().result(2).returncode == 23
    assert "local=exit 23" in caplog.text
    engine = Engine()
    engine.create_error = OSError("test launch failure")
    runtime[1].append(engine)
    with pytest.raises(Exception, match="test launch failure"):
        call().result(2)


def test_remote_job_counter(pair, monkeypatch):
    _, store, state, call = pair
    expected = remote_counts()
    assert set(expected) == {"succeeded", "failed", "timeout", "error"}

    def check_call(outcome):
        assert call().result(2).returncode == 0
        expected[outcome] += 1
        assert remote_counts() == expected

    def fail(*args):
        raise OSError("unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(_chsdk, "_remote_keys", fail)
        check_call("error")
    state.status = ComputeHordeJobStatus.REJECTED
    check_call("failed")
    state.status = ComputeHordeJobStatus.COMPLETED
    monkeypatch.setattr(store, "retrieve", fail)
    check_call("succeeded")

    monkeypatch.setattr(_chsdk.REMOTE_JOBS, "labels", fail)
    assert call().result(2).returncode == 0


def test_bounded_wait_and_late_upload_retirement(pair, runtime):
    ctx, store, _, call = pair
    store.block_upload.clear()
    runtime[1].append(Engine(blocked=("logs",)))
    future = call()
    assert store.uploading.wait(2)
    assert _common.reap_live_containers(0) in (0, 1)
    assert ctx.closed and not ctx.close_task.done()
    store.block_upload.set()
    _chsdk.finish_round(ctx)
    assert not store.objects
    with pytest.raises(LocalJobCancelledError):
        future.result(2)
    with pytest.raises(_common.RegistryClosed):
        call().result(2)


@pytest.mark.parametrize("stage", ["submission", "wait", "retrieval"])
def test_submission_and_retrieval_share_deadline(pair, caplog, monkeypatch, stage):
    ctx, store, state, call = pair
    state.stalled = stage
    release_transfer = threading.Event()
    if stage == "retrieval":
        retrieve = store.retrieve

        def blocked(*args):
            assert release_transfer.wait(8)
            return retrieve(*args)
        monkeypatch.setattr(store, "retrieve", blocked)
    expected = remote_counts()
    ctx.deadline = time.monotonic() + 3.8
    start = time.monotonic()
    try:
        assert call(timeout=30).result(5).returncode == 0
    finally:
        release_transfer.set()
    assert state.submitted.is_set()
    assert time.monotonic() - start < 4.8
    assert "TimeoutError" in caplog.text
    expected["succeeded" if stage == "retrieval" else "timeout"] += 1
    assert remote_counts() == expected
    _common.reap_live_containers()
    assert not store.objects


def test_legacy_and_unknown_bam_sources(pair, caplog):
    ctx, _, state, call = pair
    ref = ctx.reference
    ctx.reference = ref.parent.parent / ref.name
    assert call().result(2).returncode == 0
    ctx.reference = ref
    ctx.record_source(ctx.bam, None)
    assert call().result(2).returncode == 0
    assert not state.specs
    assert caplog.text.count("vcf_comparison=unavailable") == 2


@pytest.mark.parametrize("index", [".tbi", ".csi"])
def test_sample_identity_and_index(tmp_path, index):
    a, b = (tmp_path / f"{stem}.vcf.gz" for stem in "ab")
    deadline = time.monotonic() + 10
    vcf(a, csi=index == ".csi")
    vcf(b, sample="other", csi=index == ".csi")
    assert comparison.fingerprint(a, deadline, index) != comparison.fingerprint(b, deadline, index)
    vcf(b, position=90000, csi=index == ".csi")
    Path(str(a) + index).write_bytes(Path(str(b) + index).read_bytes())
    with pytest.raises((comparison.Unavailable, ValueError)):
        comparison.fingerprint(a, deadline, index)


def test_partial_retrieval_and_cleanup_retry(pair, caplog, monkeypatch):
    ctx, store, _, call = pair
    original_get = store.get_object
    original_delete = store.delete
    transient = []

    def fail_index_get(Bucket, Key):
        if Key.endswith(".tbi"):
            assert ("delete", Key.removesuffix(".tbi")) in store.events
            raise OSError("URL with secret marker")
        return original_get(Bucket, Key)

    def flaky_delete(key):
        if key.endswith(".tbi") and not transient:
            transient.append(key)
            raise OSError("URL with secret marker")
        original_delete(key)

    monkeypatch.setattr(store, "get_object", fail_index_get)
    monkeypatch.setattr(store, "delete", flaky_delete)
    assert call().result(2).returncode == 0
    _chsdk.finish_round(ctx)
    assert transient and not store.objects
    assert "vcf_comparison=unavailable reason=retrieving miner_full_hotkey.vcf.gz.tbi failed (OSError)" in caplog.text
    assert "secret marker" not in caplog.text


@pytest.mark.parametrize("pair", ["0", "1"], indirect=True)
def test_other_invocations_never_enter_comparison(pair, runtime, monkeypatch):
    _, _, state, _ = pair
    seen = []

    async def unexpected(*args):
        seen.append(args)
        raise AssertionError("unexpected remote comparison")

    monkeypatch.setattr(comparison, "run_remote", unexpected)
    for image, args in (("bcftools", ["sh", "-lc", "bcftools call"]),
                        ("freebayes", ["freebayes"]), ("deepvariant", ["run_deepvariant"]),
                        ("samtools", ["samtools", "index"]), ("happy", ["/truth/truth.vcf", "/query.vcf"]),
                        ("gatk", ["gatk", "IndexFeatureFile"])):
        command = ["docker", "run", "--rm", "--name", _common.container_name("helper"), image, *args]
        assert runtime[3](command).result(2).returncode == 0
    assert not seen and not state.specs


@pytest.mark.parametrize("pair", ["0"], indirect=True)
@pytest.mark.parametrize("tool,suffix", [("gatk", ".tbi"), ("deepvariant", ".tbi"), ("bcftools", ".csi")])
def test_remote_only_creates_caller_output(pair, runtime, tmp_path, tool, suffix):
    from templates import load_template

    ctx, _, state, _ = pair
    output = ctx.bam.parent / "miner_remote.vcf.gz"
    result = load_template(tool).variant_call(ctx.bam, ctx.reference, output, ctx.region, {"threads": 1})
    assert result["success"] and result["variant_count"] == 1
    assert len(state.specs) == 1 and not runtime[2]
    for path in (output, Path(str(output) + suffix)):
        assert path.read_bytes() == (tmp_path / "remote" / path.name).read_bytes()


@pytest.mark.parametrize("pair", ["0.25"], indirect=True)
def test_sampling_is_per_job_with_one_score_source_per_round(pair, runtime, monkeypatch, tmp_path):
    ctx, _, state, call = pair
    monkeypatch.setenv("CHSDK_LOCAL_CROSS_VALIDATION_FRACTION", "1")
    draws = iter([0.75, 0.24, 0.25, 0.9])
    monkeypatch.setattr(_chsdk, "random", lambda: next(draws))
    for miner in ("one", "two", "three", "four"):
        assert call(miner).result(3).returncode == 0
        filename = f"miner_{miner}.vcf.gz"
        assert (ctx.bam.parent / filename).read_bytes() == (tmp_path / "remote" / filename).read_bytes()
    assert len(state.specs) == 4 and len(runtime[2]) == 1


def test_late_put_after_interrupted_wait(pair, runtime):
    ctx, store, state, call = pair
    ctx.deadline = time.monotonic() + 3.5
    state.stalled = "wait"
    runtime[1].append(Engine(blocked=("logs",)))
    running = call()
    assert state.submitted.wait(2)
    # The worker's PUTs can still complete after the initial deletion.
    _common.reap_live_containers(.1)
    with pytest.raises(LocalJobCancelledError):
        running.result(2)
    keys = [v.url.removeprefix("https://storage.test/") for v in state.specs[0].output_volumes.values()]
    store.objects.update(dict.fromkeys(keys, b"late PUT"))
    assert ctx.index_key in store.objects

    async def settled():
        sweeps = [task for task in comparison._background if task.get_loop() == runtime[0].loop]
        await asyncio.wait_for(asyncio.gather(*sweeps), 8)
    runtime[0].call(settled())
    assert not store.objects


def test_delayed_watchdog_preserves_new_generation(pair):
    ctx, _, _, _ = pair
    previous = copy_context()
    _chsdk.finish_round(ctx)
    new = _common.begin_round()
    assert previous.run(_common.reap_live_containers) == 0
    assert _common._open_round == new


@pytest.mark.parametrize("module,suffix", [(bcftools, ".csi"), (deepvariant, ".tbi")])
@pytest.mark.parametrize("scenario", ["match", "mismatch", "invalid local index", "invalid remote index",
                                      "remote failure", "remote timeout", "local failure"])
def test_primary_caller_outcomes(pair, runtime, caplog, tmp_path, module, suffix, scenario):
    ctx, store, state, _ = pair
    ctx.reference.with_suffix(".dict").unlink()  # GATK-only sidecar
    ctx.built_index = False
    ctx.urls["round.bam.bai"] = "https://platform.test/accepted-index"
    output = ctx.bam.parent / "miner_test_key.vcf.gz"
    vcf(output, csi=suffix == ".csi")
    if scenario == "mismatch":
        state.genotype = "1/1"
    elif scenario == "invalid local index":
        Path(str(output) + suffix).write_bytes(b"corrupt")
    elif scenario == "invalid remote index":
        state.bad_index = True
    elif scenario == "remote failure":
        state.status = ComputeHordeJobStatus.REJECTED
    elif scenario == "remote timeout":
        ctx.deadline = time.monotonic() + 3.8
        state.stalled = "wait"
    elif scenario == "local failure":
        runtime[1].append(Engine(returncode=7))

    result = module.variant_call(ctx.bam, ctx.reference, output, ctx.region, {
        "threads": 2, "memory_gb": 8, "timeout": 15,
        "bcftools_options": {"min_MQ": 11, "variants_only": True},
        "deepvariant_options": {"model_type": "WES", "min_mapping_quality": 11, "qual_filter": 2.0},
    })
    assert result["success"] == (scenario != "local failure")
    outcome = scenario if scenario in ("match", "mismatch") else "unavailable"
    caller = "BCFtools" if module is bcftools else "DeepVariant"
    summary, = [record for record in caplog.records if "vcf_comparison=" in record.getMessage()]
    assert (summary.name, summary.levelno) == ("bittensor", logging.INFO)
    assert f"{caller} VCF comparison round=round miner=test_key attempt=" in summary.getMessage()
    assert f"vcf_comparison={outcome} reason=" in summary.getMessage()
    if outcome == "mismatch":
        directory, = diagnostics.ROOT.iterdir()
        assert f"job=test-job-1 diagnostic_dir={directory} report={directory}/report.jsonl" in summary.getMessage()
        assert directory.stat().st_mode & 0o777 == 0o700
        expected = {}
        for side, source in [("local", output.parent), ("remote", tmp_path / "remote")]:
            for name in (output.name, output.name + suffix):
                expected[f"{side}/{name}"] = (source / name).read_bytes()
        _chsdk.finish_round(ctx)
        shutil.rmtree(output.parent)
        shutil.rmtree(tmp_path / "remote")
        assert not store.objects
        assert {k: (directory / k).read_bytes() for k in expected} == expected
        assert sorted(report_events(directory)[-1]["retained"]) == sorted(expected)
    else:
        assert not diagnostics.ROOT.exists()
    spec, = state.specs
    assert spec.executor_class.value == "always_on.cpu.4c.8gb"
    assert set(spec.input_volumes) == {"/volume/data/round.bam", "/volume/data/round.bam.bai",
                                       "/volume/reference/chr20.fa", "/volume/reference/chr20.fa.fai"}
    assert spec.input_volumes["/volume/data/round.bam.bai"].url == ctx.urls["round.bam.bai"]
    assert not any(op == "upload" for op, _ in store.events)
    remote_output = "/output/" + output.name
    assert set(spec.output_volumes) == {remote_output, remote_output + suffix}
    if scenario == "match":
        keys = [vol.url.removeprefix("https://storage.test/") for vol in spec.output_volumes.values()]
        assert store.events == [("get", keys[0]), ("delete", keys[0]), ("get", keys[1]), ("delete", keys[1])]
    if module is bcftools:
        assert spec.args == ["sh", "-lc",
            "set -euo pipefail\nbcftools mpileup --threads 2 -f /volume/reference/chr20.fa -r chr20:1-100 "
            "-q 11 -Ou /volume/data/round.bam | bcftools call --threads 2 -m -v -Ou "
            "| bcftools norm --threads 2 -f /volume/reference/chr20.fa -Oz -o " + remote_output
            + "\nbcftools index --threads 2 " + remote_output]
    else:
        assert spec.args == ["/opt/deepvariant/bin/run_deepvariant", "--model_type=WES",
            "--ref=/volume/reference/chr20.fa", "--reads=/volume/data/round.bam", "--output_vcf=" + remote_output,
            "--output_gvcf=/output/miner_test_key.g.vcf.gz",
            "--intermediate_results_dir=/output/dv_intermediate_miner_test_key", "--num_shards=2",
            "--regions=chr20:1-100", "--make_examples_extra_args=min_mapping_quality=11",
            "--postprocess_variants_extra_args=qual_filter=2.0"]


@pytest.mark.parametrize("rc", [0, 1])
def test_bcftools_fallback_provenance(pair, runtime, monkeypatch, rc):
    ctx, store, state, _ = pair
    ctx.built_index = False
    index = ctx.bam.with_suffix(".bam.bai")
    index.unlink()
    run_local = runtime[0].run_local

    async def local(cmd, spec, *args):
        if spec.args[:2] == ("samtools", "index"):
            assert not state.specs and not ctx.built_index
            pysam.index(str(ctx.bam))
            runtime[1].append(Engine(returncode=rc))
        return await run_local(cmd, spec, *args)

    monkeypatch.setattr(runtime[0], "run_local", local)
    for miner in ("first", "second") if rc == 0 else ("first",):
        output = ctx.bam.parent / f"miner_{miner}.vcf.gz"
        vcf(output, csi=True)
        result = bcftools.variant_call(ctx.bam, ctx.reference, output, ctx.region, {"threads": 1})
        assert result["success"] == (rc == 0)
    assert ctx.built_index == (rc == 0)
    if rc:
        assert "Failed to create BAM index" in result["error"]
        assert not state.specs and not store.events
    else:
        assert len(state.specs) == 2
        assert store.events.count(("upload", ctx.index_key)) == 1
        for job in state.specs:
            assert job.input_volumes["/volume/data/round.bam.bai"].url.endswith(ctx.index_key)
        _chsdk.finish_round(ctx)
        assert not store.objects


@pytest.mark.parametrize("index", [".tbi", ".csi"])
def test_records_at_same_position_compared_in_order(tmp_path, index):
    header = "##fileformat=VCFv4.2\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
    rows = [f"chr20\t10\t.\tA\t{alt}\t.\tPASS\t.\n" for alt in ("C", "G")]
    fingerprints = []
    for name, records in [("local", rows), ("remote", reversed(rows))]:
        plain = tmp_path / f"{name}.vcf"
        plain.write_text(header + "".join(records))
        path = pysam.tabix_index(str(plain), preset="vcf", csi=index == ".csi")
        fingerprints.append(comparison.fingerprint(Path(path), time.monotonic() + 5, index))
    assert fingerprints[0] != fingerprints[1]


def row(pos, alt="C", sample="0/1:60:60,0,90", qual="60", chrom="chr20"):
    return f"{chrom}\t{pos}\t.\tA\t{alt}\t{qual}\tPASS\t.\tGT:GQ:PL\t{sample}"


def diagnose(tmp_path, local_rows, remote_rows, remote_sample="sample"):
    path = tmp_path / "miner_synthetic.vcf.gz"
    download = tempfile.TemporaryDirectory(dir=tmp_path)
    vcf(path, rows=local_rows)
    vcf(Path(download.name) / path.name, rows=remote_rows, sample=remote_sample)
    deadline = time.monotonic() + 10
    fingerprints = comparison.compare(download, path, deadline)
    assert fingerprints is not None
    mismatch = diagnostics.Mismatch("synthetic-job", "DeepVariant", "round", "synthetic", "attempt")
    mismatch.collect(download, path, ".tbi", fingerprints, deadline)
    assert not Path(download.name).exists()
    return report_events(mismatch.directory)


def test_header_only_mismatch(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="bittensor")
    events = diagnose(tmp_path, [row(10)], [row(10)], remote_sample="other")
    summary, end = events
    assert summary["local_header"].endswith("\tsample")
    assert summary["remote_header"].endswith("\tother")
    assert summary["local_records"] == summary["remote_records"] == 1
    assert summary["local_sha256"] == summary["remote_sha256"]
    assert end["report_complete"] and end["preview_complete"] and end["differences"] == 0
    assert "remote_header" in caplog.text and summary["local_sha256"] in caplog.text


def test_exact_field_values_and_bounded_log(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="bittensor")
    long_pl = ",".join(["255"] * 100)
    events = diagnose(tmp_path, [row(i) for i in range(1, 7)],
                      [row(i, sample=f"1/1:60.0:{long_pl}", qual="60.00") for i in range(1, 7)])
    summary, *changes, end = events
    assert summary["local_sha256"] != summary["remote_sha256"]
    assert [(d["field"], d["local"], d["remote"]) for d in changes[:4]] == [
        ("QUAL", "60", "60.00"), ("sample.GT", "0/1", "1/1"), ("sample.GQ", "60", "60.0"),
        ("sample.PL", "60,0,90", long_pl)]
    assert len(changes) == end["differences"] == 24
    assert changes[-1]["locus"] == "chr20:6"
    assert end["report_complete"] and not end["preview_complete"]
    assert caplog.text.count("CHSDK VCF difference job=") == 10
    assert long_pl not in caplog.text and '"preview_complete": false' in caplog.text


def test_indels_duplicates_and_order(tmp_path):
    a, b = row(10), row(10, "G")
    shared = [row(11), row(20)]
    summary, *changes, end = diagnose(tmp_path, [a, a, b, *shared, row(25), row(30)],
                                      [b, a, *shared, row(26), row(30)])
    assert summary["local_records"] == 7 and summary["remote_records"] == 6
    assert [(d["locus"], d["kind"]) for d in changes] == [
        ("chr20:10", "local_only"), ("chr20:10", "order"),
        ("chr20:25", "local_only"), ("chr20:26", "remote_only")]
    assert changes[0]["local"] == a and changes[1]["record"] == b
    assert changes[1]["local"] == 3 and changes[1]["remote"] == 1
    assert changes[2]["local"] == row(25) and changes[3]["remote"] == row(26)
    assert end["report_complete"] and end["preview_complete"]


def test_contig_order_only(tmp_path):
    a, b = row(1, chrom="chr2"), row(1, chrom="chr10")
    _, change, end = diagnose(tmp_path, [a, b], [b, a])
    assert change == dict(event="difference", locus="chr10", kind="contig_order", local=2, remote=1)
    assert end["report_complete"] and end["differences"] == 1


def test_concurrent_mismatches_with_same_identifiers(tmp_path, mismatch_root):
    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = []
        for pos in [10, 20]:
            source = tmp_path / str(pos)
            source.mkdir()
            attempts.append(pool.submit(diagnose, source, [], [row(pos)]))
        for pos, attempt in zip([10, 20], attempts):
            summary, change, end = attempt.result()
            assert summary["local_records"] == 0 and summary["remote_records"] == 1
            assert change["kind"] == "remote_only" and change["remote"] == row(pos)
            assert end["report_complete"]
    directories = list(mismatch_root.glob("synthetic-job-*"))
    assert len(directories) == 2
    for path in directories:
        with gzip.open(path / "remote/miner_synthetic.vcf.gz", "rt") as vcf_stream:
            assert vcf_stream.readlines()[-1].rstrip() == report_events(path)[1]["remote"]


def test_copy_failure_preserves_mismatch_and_other_files(pair, caplog, monkeypatch):
    _, _, state, call = pair
    state.genotype = "1/1"
    copyfile = shutil.copyfile

    def copy(src, dest):
        if dest.parent.name == "local" and src.name.endswith(".tbi"):
            dest.write_bytes(b"partial")
            raise OSError("private exception text")
        return copyfile(src, dest)
    monkeypatch.setattr(shutil, "copyfile", copy)
    assert call().result(2).returncode == 0
    directory, = diagnostics.ROOT.iterdir()
    events = report_events(directory)
    expected = ["local/miner_full_hotkey.vcf.gz", "remote/miner_full_hotkey.vcf.gz",
                "remote/miner_full_hotkey.vcf.gz.tbi"]
    assert events[-1]["retained"] == expected
    assert all((directory / f).is_file() for f in expected)
    assert [p.name for p in (directory / "local").iterdir()] == ["miner_full_hotkey.vcf.gz"]
    assert any(e.get("operation") == "copy local/miner_full_hotkey.vcf.gz.tbi" for e in events)
    assert "vcf_comparison=mismatch" in caplog.text and "vcf_comparison=unavailable" not in caplog.text
    assert "private exception text" not in caplog.text


def test_report_timeout_preserves_mismatch_and_deadline(pair, caplog, monkeypatch):
    ctx, _, state, call = pair
    state.genotype = "1/1"
    ctx.deadline = time.monotonic() + 3.8
    started, release = threading.Event(), threading.Event()

    def blocked(*args):
        started.set()
        assert release.wait(8)
        raise TimeoutError()

    monkeypatch.setattr(diagnostics, "_differences", blocked)
    future = call(timeout=15)
    try:
        assert started.wait(2)
        assert future.result(5).returncode == 0
        assert time.monotonic() < ctx.deadline + 1
        assert "vcf_comparison=mismatch" in caplog.text and "vcf_comparison=unavailable" not in caplog.text
        assert "error=TimeoutError preview_complete=false report_complete=false" in caplog.text
    finally:
        release.set()


def test_report_failure_marks_partial_evidence(pair, caplog, monkeypatch):
    _, _, state, call = pair
    state.genotype = "1/1"

    def broken(*args):
        yield dict(locus="chr20:10", kind="field", field="sample.GT", local="0/1", remote="1/1")
        raise OSError("private exception text")
    monkeypatch.setattr(diagnostics, "_differences", broken)
    assert call().result(2).returncode == 0
    directory, = diagnostics.ROOT.iterdir()
    _, change, error, end = report_events(directory)
    assert change["field"] == "sample.GT" and error["error"] == "OSError"
    assert len(end["retained"]) == 4 and not end["report_complete"] and not end["preview_complete"]
    assert "vcf_comparison=mismatch" in caplog.text and "vcf_comparison=unavailable" not in caplog.text
    assert '"report_complete": false' in caplog.text and "private exception text" not in caplog.text


def assert_external_report(state, attempt, version, local, vcf_comparison):
    original, reporter = state.clients
    assert reporter.settings == original.settings
    details = {
        "reason": "Minos SN107 combined_final score mismatch",
        "round_id": "round",
        "caller": "DeepVariant",
        "attempt": attempt,
        "scoring_version": version,
        "local_score": local,
        "remote_score": 0.3,
        "difference": 0.3 - local,
        "positive_score_tolerance": 1e-9,
        "vcf_comparison": vcf_comparison,
    }
    if vcf_comparison == "mismatch":
        directory, = diagnostics.ROOT.iterdir()
        evidence = report_events(directory)[0]
        fields = ("local_records", "remote_records", "local_sha256", "remote_sha256")
        details["vcf"] = {key: evidence[key] for key in fields}
    state.report.assert_awaited_once_with("test-job-1", details)


def score_submission(pair, runtime, tmp_path, monkeypatch, version, scenario):
    from neurons.validator import Validator
    from tests.test_scoring_chain import HEADER, _row

    runner = runtime[0]
    ctx, store, state, _ = pair
    work = ctx.bam.parent
    query = work / "miner_test_key.vcf.gz"
    vcf(query, rows=[row(10)])
    different_genotype = scenario in ("different genotype", "different genotype without index",
                                       "external report failure", "external report timeout")
    genotype = "1/1" if different_genotype else "0/1"
    state.rows = [row(10, sample=f"{genotype}:58:58,0,85", qual="58")]
    if scenario == "external report failure":
        state.report.side_effect = RuntimeError("private facilitator response")
    if scenario == "external report timeout":
        async def stalled(*args):
            await asyncio.sleep(60)

        monkeypatch.setattr(comparison, "REPORT_TIMEOUT_SECONDS", 0.05)
        state.report.side_effect = stalled
    if scenario == "capacity":
        state.status = ComputeHordeJobStatus.REJECTED
    if scenario == "report failure":
        monkeypatch.setattr(diagnostics, "_differences", Mock(side_effect=OSError()))
    if scenario == "invalid index":
        state.bad_index = True
    if scenario in ("missing index", "different genotype without index"):
        retrieve = store.retrieve

        def missing_index(key, directory, name, deadline):
            if name.endswith(".tbi"):
                raise FileNotFoundError(name)
            return retrieve(key, directory, name, deadline)

        monkeypatch.setattr(store, "retrieve", missing_index)

    truth = work / "truth.vcf.gz"
    vcf(truth)
    mutations = work / "mutations.vcf.gz"
    vcf(mutations)
    sdf, bed = tmp_path / "ref.sdf", tmp_path / "confident.bed"
    sdf.mkdir()
    bed.touch()
    inputs = dict(truth_vcf=str(truth), mutations_vcf=str(mutations), region=ctx.region,
                  reference_fasta=str(ctx.reference), reference_sdf=str(sdf), confident_bed=str(bed))

    def happy(query_vcf, **kwargs):
        assert kwargs == inputs
        path = Path(query_vcf)
        with gzip.open(path, "rt") as stream:
            lines = stream.readlines()
        remote = "##source=remote\n" in lines
        if remote and scenario == "remote scoring error":
            raise RuntimeError("hap.py failed")
        if not remote and scenario == "local scoring error":
            return None
        record, = (line.split() for line in lines if not line.startswith("#"))
        gt = record[-1].split(":")[0]
        decision = "TP" if gt == "0/1" else "FN"
        annotated = path.parent / f"happy_{path.stem}.vcf.gz"
        plain = annotated.with_suffix("")
        plain.write_text(HEADER + _row(10, "A", "C", decision, decision, qgt=gt))
        pysam.tabix_compress(str(plain), str(annotated), force=True)
        # hap.py uses the same prefix on both sides.
        (path.parent / f"happy_{path.stem}.summary.csv").write_text(str(path))
        return dict(f1_snp=float(decision == "TP"), truth_total_snp=1, fp_per_target=0.0)

    validator = object.__new__(Validator)
    validator._round_pinned_version = (ctx.round_id, version)
    validator._scoring_cfg = dict(threads_per_job=1, mem_per_job_gb=8)
    validator.happy_scorer = SimpleNamespace(score_vcf=Mock(side_effect=happy))
    validator.wallet = SimpleNamespace(hotkey=SimpleNamespace(ss58_address="validator"))
    validator.platform_client = SimpleNamespace(upload_file_to_s3=AsyncMock(return_value=True))
    validator.platform_client.submit_score = AsyncMock(return_value={"accepted": True, "score_id": "id"})
    validator.platform_client.submit_variant_results = AsyncMock()
    validator.score_tracker = SimpleNamespace(update=Mock(side_effect=lambda miner, score: score))
    submitted = []
    asyncio.run(validator._score_single_miner(
        ctx.round_id, dict(miner_hotkey="test_key", tool_name="deepvariant"), {}, work,
        ctx.bam, ctx.reference, sdf, bed, truth, ctx.region, submitted, {}, mutations,
    ))

    async def finish_background_work():
        tasks = [task for task in comparison._background if task.get_loop() == asyncio.get_running_loop()]
        await asyncio.wait_for(asyncio.gather(*tasks), 2)

    runner.call(finish_background_work())
    assert all(client.closed for client in state.clients)
    return validator, query, submitted


@pytest.mark.parametrize("version,scenario,expected", [
    ("v2", "confidence", "match"), ("v1", "confidence", "match"),
    ("v2", "different genotype", "mismatch"), ("v2", "remote scoring error", "unavailable"),
    ("v2", "local scoring error", "unavailable"), ("v2", "capacity", "unavailable"),
    ("v2", "report failure", "match"), ("v2", "invalid index", "match"),
    ("v2", "missing index", "match"), ("v2", "different genotype without index", "mismatch"),
    ("v2", "external report failure", "mismatch"), ("v2", "external report timeout", "mismatch"),
])
def test_validator_compares_ranked_scores(pair, runtime, tmp_path, caplog, monkeypatch, version, scenario, expected):
    validator, query, submitted = score_submission(pair, runtime, tmp_path, monkeypatch, version, scenario)
    work, state, engines = query.parent, pair[2], runtime[2]
    if expected != "mismatch":
        state.report.assert_not_awaited()
        assert len(state.clients) == 1

    summary, = [rec.message for rec in caplog.records if "score_comparison=" in rec.message]
    no_diagnostics = scenario in ("capacity", "invalid index", "missing index", "different genotype without index")
    debug = "unavailable" if no_diagnostics else "mismatch"
    assert f"score_comparison={expected} vcf_comparison={debug} result={expected}" in summary
    assert "DeepVariant comparison round=round miner=test_key attempt=minos-" in summary
    assert f"job=test-job-1 scoring_version={version}" in summary
    paths = [Path(c.kwargs["query_vcf"]) for c in validator.happy_scorer.score_vcf.call_args_list]
    assert paths[0] == query
    if scenario == "capacity":
        assert paths == [query]
        assert "remote_score=None difference=None" in summary and "remote job rejected" in summary
    else:
        assert len(paths) == 2 and paths[1].parent != work and paths[1].name == query.name
        assert not paths[1].parent.exists()
    if scenario == "local scoring error":
        assert submitted == []
        validator.platform_client.submit_score.assert_not_awaited()
        validator.score_tracker.update.assert_not_called()
        assert "local_score=None remote_score=1.0 difference=None" in summary
    else:
        validator.platform_client.submit_score.assert_awaited_once()
        kwargs = validator.platform_client.submit_score.await_args.kwargs
        local = kwargs["additional_metrics"]["combined_final"]
        assert kwargs["scoring_version"] == version
        assert submitted == ["test_key"]
        validator.score_tracker.update.assert_called_once_with("test_key", local)
        assert f"local_score={local} " in summary
        assert (work / f"happy_{query.stem}.summary.csv").read_text() == str(query)
        uploads = validator.platform_client.upload_file_to_s3.await_args_list
        assert [Path(c.args[0]) for c in uploads] == [query, work / f"happy_{query.stem}.vcf.gz"]
        if expected == "match":
            assert f"remote_score={local} difference=0.0" in summary
        elif expected == "mismatch":
            assert f"remote_score=0.3 difference={0.3 - local}" in summary
            assert_external_report(state, engines[0].create_kwargs["name"], version, local, debug)
            if scenario == "external report failure":
                assert "external report failed job=test-job-1 error=RuntimeError" in caplog.text
                assert "private facilitator response" not in caplog.text
            elif scenario == "external report timeout":
                assert "external report failed job=test-job-1 error=TimeoutError" in caplog.text
            else:
                assert "external report sent job=test-job-1" in caplog.text
    if scenario == "remote scoring error":
        assert "remote_score=None difference=None" in summary and "RuntimeError" in summary
    if scenario == "confidence":
        directory, = diagnostics.ROOT.iterdir()
        assert f"report={directory}/report.jsonl" in summary
        events = report_events(directory)
        assert {e["field"] for e in events if e["event"] == "difference"} == {"QUAL", "sample.GQ", "sample.PL"}
        assert len(events[-1]["retained"]) == 4


@pytest.mark.parametrize("pair,draw,sampled", [
    ("0", 0.0, False), ("0.25", 0.25, False), ("0.25", 0.24, True),
], indirect=["pair"])
def test_remote_scores_and_artifacts_for_all_jobs(pair, runtime, tmp_path, caplog, monkeypatch, draw, sampled):
    monkeypatch.setattr(_chsdk, "random", lambda: draw)
    validator, query, submitted = score_submission(pair, runtime, tmp_path, monkeypatch, "v2", "different genotype")
    state, engines = pair[2], runtime[2]
    assert len(state.specs) == 1 and len(engines) == int(sampled)
    assert submitted == ["test_key"]
    validator.score_tracker.update.assert_called_once_with("test_key", 0.3)
    client = validator.platform_client
    client.submit_score.assert_awaited_once()
    score = client.submit_score.await_args.kwargs
    assert score["snp_f1"] == 0 and score["additional_metrics"]["combined_final"] == 0.3
    remote = (tmp_path / "remote" / query.name).read_bytes()
    assert score["output_vcf_sha256"] == hashlib.sha256(remote).hexdigest()
    uploads = [Path(c.args[0]) for c in client.upload_file_to_s3.await_args_list]
    assert uploads == [query, query.parent / f"happy_{query.stem}.vcf.gz"]
    assert query.read_bytes() == remote
    assert client.submit_variant_results.await_args.kwargs["results"][0]["called_genotype"] == "1/1"
    assert validator.happy_scorer.score_vcf.call_count == 1 + int(sampled)
    assert not list(query.parent.glob("minos-chsdk-*"))
    if sampled:
        assert_external_report(state, engines[0].create_kwargs["name"], "v2", 1.0, "mismatch")
        directory, = diagnostics.ROOT.iterdir()
        assert (directory / "remote" / query.name).read_bytes() == remote
        assert (directory / "local" / query.name).read_bytes() != remote
    else:
        assert "local_score=None remote_score=0.3" in caplog.text
        assert "local caller skipped" in caplog.text
        state.report.assert_not_awaited()


@pytest.mark.parametrize("pair", ["0.5"], indirect=True)
@pytest.mark.parametrize("scenario", ["capacity", "invalid index", "missing index", "remote scoring error",
                                     "local caller error", "local launch error", "local scoring error"])
def test_sample_never_changes_score_source(pair, runtime, tmp_path, monkeypatch, scenario):
    monkeypatch.setattr(_chsdk, "random", lambda: 0.1)
    if scenario == "local caller error":
        runtime[1].append(Engine(returncode=23))
    if scenario == "local launch error":
        engine = Engine()
        engine.create_error = OSError("test launch failure")
        runtime[1].append(engine)
    validator, query, submitted = score_submission(pair, runtime, tmp_path, monkeypatch, "v2", scenario)
    assert len(pair[2].specs) == len(runtime[2]) == 1
    pair[2].report.assert_not_awaited()
    if scenario.startswith("local"):
        assert submitted == ["test_key"]
        validator.platform_client.submit_score.assert_awaited_once()
        validator.score_tracker.update.assert_called_once_with("test_key", 1.0)
        assert query.read_bytes() == (tmp_path / "remote" / query.name).read_bytes()
    else:
        assert submitted == []
        validator.platform_client.submit_score.assert_not_awaited()
        validator.score_tracker.update.assert_not_called()
        if scenario != "remote scoring error":
            validator.platform_client.upload_file_to_s3.assert_not_awaited()
    assert not list(query.parent.glob("minos-chsdk-*"))


@pytest.mark.parametrize("local,remote,expected", [
    (0.5, 0.5000000009, "match"), (0.5, 0.5000000011, "mismatch"),
    (0.0, 0.0, "match"), (0.0, 1e-12, "mismatch"),
])
def test_score_comparison_ranking_precision(local, remote, expected):
    from templates._chsdk_scoring import ranking_scores_match

    assert ranking_scores_match(local, remote) == (expected == "match")
