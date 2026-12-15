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
CHSDK_LOCAL_CROSS_VALIDATION_FRACTION=1
```

The validator uses these explicit credentials for GetObject, PutObject and
DeleteObject under `chsdk/` and discovers the bucket region with HeadBucket.
The worker gets time-limited URLs for integration-owned objects.

## Local sampling and score source

The validator sends every eligible GATK HaplotypeCaller, DeepVariant and
BCFtools pipeline job to Compute Horde. Set `CHSDK_LOCAL_CROSS_VALIDATION_FRACTION` to a number
from `0` to `1` and restart the validator. Each job is sampled independently,
so the fraction in a small round can vary.

| Value | Local caller runs | Output used for submission, audit files and ranking |
| --- | --- | --- |
| `1` (default) | Every job | Local |
| `0.25` | About 25% of jobs | CH for every job, including local samples |
| `0` | None | CH for every job |

Below `1`, a failed CH job, missing or invalid output or index, or unavailable
CH score leaves the miner for platform backfill. A failed local check does
not disqualify a valid CH result. Only sampled jobs can produce mismatch reports.

The validator runs hap.py locally on the selected output and uses a private
directory for the comparison score. Both use the same inputs and round scoring
version. The comparison adapter supports v1 and v2. FreeBayes, helper jobs and
the native runner are unaffected.

Each worker receives the round BAM and BAI and the chromosome FASTA and FAI
as separate files. GATK also receives its dictionary. The BAM and downloaded
BAI use their accepted platform URLs. A BAI built during round preparation
or by BCFtools' local samtools fallback is uploaded once per round.
Reference files use the chromosome's installer inventory. A
cached BAM from an earlier process has no observed download URL. Below `1` the
validator downloads it again. At `1` it keeps the cache and skips the remote
comparison. Legacy or custom references outside the inventory cannot run on CH.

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

The score comparison record includes the caller, round, miner, attempt, CH job
UUID when known, scoring version, both full-precision `combined_final` scores,
and `difference` (remote minus local). `score_comparison=match` means the scores
tie at local ranking precision. ScoreTracker uses an inclusive absolute tolerance
of 1e-9 for positive scores and excludes zero from ranking. A valid zero therefore
matches only another zero. `score_comparison=mismatch` means both scores were
measured and differ at that precision. The existing `result` field carries this
score verdict. A missing score produces `score_comparison=unavailable` and a
reason, including for rejected remote jobs.

The separate `vcf_comparison` checks the VCF column header and all decompressed
record lines in order. It also streams each VCF through its own tabix index and
verifies that indexed retrieval reproduces the sequential read.

## Automatic mismatch reports

When `score_comparison=mismatch`, Minos calls
`ComputeHordeClient.report_external_cheated_job()` once for the original
Compute Horde job UUID. The submitting hotkey signs the report and must be
allowlisted by Compute Horde. A VCF difference alone, a failed job or an
unavailable score does not trigger a report.

The report includes the round ID, caller, attempt, scoring version, local and
remote `combined_final` scores, their difference, the positive-score tolerance
and the VCF comparison verdict. When the VCFs differ, it also includes each
side's record count and ordered-record SHA-256 digest. Raw records, headers,
the Minos miner hotkey, file paths and transfer URLs stay out of the report.

Reporting runs in the background with a 10-second timeout. Search the log for
`CHSDK external report sent` or `CHSDK external report failed` and the job UUID.
A failed report leaves scoring, ranking and diagnostics unchanged.
Pending reports are held in memory and do not survive a validator restart.

## Inspecting a mismatch

Search the validator's PM2 log for `job=<CH job UUID>`. When the VCFs differ,
the score comparison record includes the absolute `report` path. The VCF detail
line also gives the `diagnostic_dir`. To find the files directly on the validator
host, run the following as the validator user.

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
deadline failure. VCF reports are retained for differing records or headers
even when the two scores match. A diagnostic failure leaves the measured
score comparison intact.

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
