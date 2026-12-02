# Compute Horde caller comparison

Minos defaults to the native container runner. To enable comparison, install
the optional runner and configure the validator's environment.

```bash
python -m pip install -r requirements-chsdk.txt
```

```dotenv
CONTAINER_RUNNER=chsdk
CHSDK_S3_BUCKET=<private bucket>
CHSDK_S3_ACCESS_KEY_ID=<access key>
CHSDK_S3_SECRET_ACCESS_KEY=<secret key>
```

The validator uses these explicit credentials for GetObject, PutObject and
DeleteObject under `chsdk/` and discovers the bucket region with HeadBucket.
The worker gets time-limited URLs for integration-owned objects.

GATK HaplotypeCaller, DeepVariant and the BCFtools mpileup/call/norm pipeline
run concurrently through local Docker and Compute Horde using their original
caller images. The comparison logs each execution status, elapsed time and
outcome. Minos passes the local candidate to hap.py once and preserves the
local runner's result or exception. FreeBayes, helper jobs and hap.py run locally.

Each worker receives the round BAM and BAI and the chromosome FASTA and FAI
as separate files. GATK also receives its dictionary. The BAM and downloaded
BAI use their accepted platform URLs. A BAI built during round preparation
or by BCFtools' local samtools fallback is uploaded once per round.
Reference files use the chromosome's installer inventory. A
cache populated before this preparation has unknown download provenance, and
a legacy or custom reference outside the standard inventory is unavailable
for comparison.

The executor cache uses the validator's project-relative file paths as keys.
The BAM and BAI share the validator's round directory, where `<hash>` is the
first 16 hex digits of the SHA-256 of the round ID. A downloaded and a locally
built BAI use the same key. Reference keys are shared across rounds on the
same chromosome.

| Input cache key | TTL |
| --- | --- |
| `output/scoring/round_<hash>/round.bam` | 2 hours |
| `output/scoring/round_<hash>/round.bam.bai` | 2 hours |
| `datasets/reference/<chrom>/<chrom>.fa` | 1 week |
| `datasets/reference/<chrom>/<chrom>.fa.fai` | 1 week |
| `datasets/reference/<chrom>/<chrom>.dict` | 1 week |

The job uses namespace `SN107.0` and executor class `always_on.cpu.4c.8gb`.
The caller timeout and assigned submit window bound the comparison. Without an
assignment, the caller timeout applies. At submission, about 20% of the remaining
seconds are allocated to input download, 10% to upload, and the balance to execution.

DeepVariant writes its gVCF and intermediate files under the worker's writable
`/output`. Shard count and model options carry over
from the local invocation. Input size, intermediate disk usage and inference
time determine which rounds fit. The v1 client selects an executor class and
does not report per-worker free scratch or available memory before submission.

The BCFtools image uses the validator UID/GID locally. The v1 remote job spec
has no user. The executor's uploader needs read access to both result files.

Requests are signed using the validator's `WALLET_NAME` and `WALLET_HOTKEY`,
falling back to `--wallet.name` and `--wallet.hotkey` (both default to
`default`). The runner also honors `--wallet.path`. The target validator
defaults to `5Hjbf5s2Cb4xuYGLKUGVEkwQrMpSMYvnatJxVenMnjodtEKi` and
can be selected with the existing `CHSDK_VALIDATOR_HOTKEY`.

Each attempt signs a distinct PUT for the candidate VCF and its index (TBI
for GATK and DeepVariant, CSI for BCFtools). The validator
deletes each output immediately after retrieval. Round finalization retires
the shared index after outstanding uploads and any still-valid GET issued to
an ambiguously submitted job. The v1 remote SDK has no job cancellation API.
After an ambiguous submission or interrupted wait, Minos schedules another deletion
after the signed PUT expiry and upload window. These cleanups run in memory.
An S3 lifecycle expiration on the integration prefix can cover validator
process loss or persistent deletion failures.

The check compares the VCF column header and all decompressed record lines in order.
It also streams each VCF through its own tabix index and verifies that indexed
retrieval reproduces the sequential read.

## Inspecting a mismatch

Search the validator's PM2 log for `job=<CH job UUID>`. The comparison
line with `result=mismatch` gives the caller, round, miner, attempt,
`diagnostic_dir` and absolute `report` path. To find the files directly
on the validator host, run the following as the validator user.

```bash
job='<CH job UUID>'
find /tmp/minos-chsdk-mismatches -mindepth 1 -maxdepth 1 -type d -name "$job-*"
```

Each private attempt directory has this layout for GATK and DeepVariant.
BCFtools retains `miner_<miner>.vcf.gz.csi` alongside each VCF.

```text
/tmp/minos-chsdk-mismatches/<CH job UUID>-<unique suffix>/
├── report.jsonl
├── local/
│   ├── miner_<miner>.vcf.gz
│   └── miner_<miner>.vcf.gz.tbi
└── remote/
    ├── miner_<miner>.vcf.gz
    └── miner_<miner>.vcf.gz.tbi
```

The files are byte-for-byte copies taken before download cleanup. They
survive round cleanup and remain subject to the host's `/tmp` retention.
The `summary` in the log and report gives both record counts, ordered-record
SHA-256 fingerprints and, when different, both column headers. The log shows
up to ten differences with string values limited to 160 characters. The
JSON Lines report streams full values. Record order entries give one-based
positions within the locus, and contig order entries give contig ranks.

The `end` entry lists the files successfully retained. `preview_complete`
is false when the log omits differences or shortens a value. A false
`report_complete` or missing `end` entry means the report is incomplete.
Look for `diagnostic_error` under the same job UUID for a copy, report or
deadline failure. The mismatch verdict stands and local scoring continues.

## Prometheus metrics

Set `CHSDK_METRICS_PORT=9111` in the validator environment and restart the
validator to enable scraping. An unset port disables the listener. An explicitly
empty port selects 9111. `CHSDK_METRICS_ADDR` defaults to `0.0.0.0` so the
node's Docker nginx can reach the host listener through its host gateway.
Central Prometheus scrapes `/validator-metrics/` on nginx.

`sn107_chsdk_remote_jobs_total` counts each remote call once. Its `outcome`
label starts at zero for all four values. `succeeded` and `failed` reflect
the terminal SDK job status, even if output retrieval or comparison later
fails. `timeout` counts calls that exhaust their remote time budget before
a terminal status is observed. `error` covers other interruptions and errors,
including key, submission and network failures.

## Verification

```bash
python -m pytest
MINOS_CHSDK_DOCKER_TESTS=1 python -m pytest tests/test_chsdk_docker.py tests/test_chsdk_gatk_docker.py
```

The caller Docker tests run each original image locally for both sides of the
comparison, with the SDK serializer, HTTP transfers and a loopback S3 emulator.
These tests require the caller images, the samtools image and `moto_server` on PATH
(from the `moto[server]` test package).
