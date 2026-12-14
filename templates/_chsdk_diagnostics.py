"""Retain the original files and explain a previously established VCF mismatch."""
import json
import os
import re
import shutil
import stat
import time
from collections import defaultdict, deque
from itertools import groupby, zip_longest
from pathlib import Path
from uuid import uuid4

import bittensor as bt
import pysam


ROOT = Path("/tmp/minos-chsdk-mismatches")
PREVIEW_LIMIT = 10
VALUE_LIMIT = 160


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise TimeoutError()


def _sample_fields(value, fmt):
    if value is None:
        return {}
    names = fmt.split(":") if fmt else []
    return {names[i] if i < len(names) else f"[{i + 1}]": v for i, v in enumerate(value.split(":"))}


def _changed_fields(left, right, columns):
    local, remote = left.split("\t"), right.split("\t")
    for i, (a, b) in enumerate(zip_longest(local, remote)):
        name = columns[i] if i < len(columns) else f"column[{i + 1}]"
        if i >= 9 and (a != b or local[8] != remote[8]):
            x = _sample_fields(a, local[8] if len(local) > 8 else None)
            y = _sample_fields(b, remote[8] if len(remote) > 8 else None)
            decoded_change = False
            for key in dict.fromkeys((*x, *y)):
                if x.get(key) != y.get(key):
                    yield f"{name}.{key}", x.get(key), y.get(key)
                    decoded_change = True
            if decoded_change:
                continue
        if a != b:
            yield name, a, b


def _pair_occurrences(local, remote):
    """Match exact occurrences first so extra copies do not shift their neighbours."""
    by_row = defaultdict(deque)
    for j, row in enumerate(remote):
        by_row[row].append(j)
    pairs = {}
    for i, row in enumerate(local):
        if by_row[row]:
            pairs[i] = by_row[row].popleft()

    # Among edited calls prefer the same alleles, then pair remaining replacements.
    used = set(pairs.values())
    by_allele = defaultdict(deque)
    for j, row in enumerate(remote):
        if j not in used:
            by_allele[tuple(row.split("\t", 5)[3:5])].append(j)
    for i, row in enumerate(local):
        if i not in pairs:
            candidates = by_allele[tuple(row.split("\t", 5)[3:5])]
            if candidates:
                pairs[i] = candidates.popleft()
    used = set(pairs.values())
    local_remaining = (i for i in range(len(local)) if i not in pairs)
    remote_remaining = (j for j in range(len(remote)) if j not in used)
    pairs.update(zip(local_remaining, remote_remaining))
    return pairs


def _at_locus(local, remote, columns):
    if local == remote:
        return
    pairs = _pair_occurrences(local, remote)
    highest = -1
    for i, row in enumerate(local):
        if i not in pairs:
            yield dict(kind="local_only", local=row, remote=None)
            continue
        j = pairs[i]
        if j < highest:
            yield dict(kind="order", record=row, local=i + 1, remote=j + 1)
        highest = max(highest, j)
        if row != remote[j]:
            for field, a, b in _changed_fields(row, remote[j], columns):
                yield dict(kind="field", field=field, local=a, remote=b)
    used = set(pairs.values())
    for j, row in enumerate(remote):
        if j not in used:
            yield dict(kind="remote_only", local=None, remote=row)


def _positions(index, chrom, deadline):
    def position(row):
        _check_deadline(deadline)
        return int(row.split("\t", 2)[1])

    for pos, rows in groupby(index.fetch(chrom), key=position):
        yield pos, list(rows)


def _differences(local, remote, suffix, columns, deadline):
    # Tabix guarantees position ordering within each contig. Visit contigs by
    # name so different contig orders do not masquerade as missing records.
    with pysam.TabixFile(str(local), index=str(local) + suffix) as a, \
            pysam.TabixFile(str(remote), index=str(remote) + suffix) as b:
        left_order = {chrom: i for i, chrom in enumerate(a.contigs, 1)}
        right_order = {chrom: i for i, chrom in enumerate(b.contigs, 1)}
        highest = 0
        for chrom in dict.fromkeys((*left_order, *right_order)):
            if chrom in left_order and chrom in right_order:
                rank = right_order[chrom]
                if rank < highest:
                    yield dict(locus=chrom, kind="contig_order", local=left_order[chrom], remote=rank)
                highest = max(highest, rank)
            left = _positions(a, chrom, deadline) if chrom in left_order else iter(())
            right = _positions(b, chrom, deadline) if chrom in right_order else iter(())
            x, y = next(left, None), next(right, None)
            while x or y:
                pos = min(group[0] for group in (x, y) if group)
                local_rows = x[1] if x and x[0] == pos else []
                remote_rows = y[1] if y and y[0] == pos else []
                for item in _at_locus(local_rows, remote_rows, columns):
                    yield dict(locus=f"{chrom}:{pos}", **item)
                if local_rows:
                    x = next(left, None)
                if remote_rows:
                    y = next(right, None)


def record_summary(local, remote):
    """Summarize ordered records without disclosing headers or raw variants."""
    return dict(local_records=local.count, remote_records=remote.count,
                local_sha256=local.digest.hex(), remote_sha256=remote.digest.hex())


class Mismatch:
    def __init__(self, job, caller, round_label, miner, attempt):
        self.context = dict(job=job, caller=caller, round=round_label, miner=miner, attempt=attempt)
        prefix = re.sub(r"[^a-zA-Z0-9_-]", "_", job)[:80]
        self.directory = ROOT / f"{prefix}-{uuid4().hex}"
        self.report = self.directory / "report.jsonl"
        self.retained = []
        self.stream = None
        self.report_failed = False
        self.preview_clipped = False

    def _log(self, event, data):
        clipped = {}
        for key, value in data.items():
            if isinstance(value, str) and len(value) > VALUE_LIMIT:
                value = value[:VALUE_LIMIT] + "…"
                self.preview_clipped = True
            clipped[key] = value
        bt.logging.info(f"CHSDK VCF {event} job={self.context['job']} {json.dumps(clipped, ensure_ascii=True)}")

    def _write(self, event, data):
        if self.stream is not None and not self.report_failed:
            try:
                self.stream.write(json.dumps(dict(event=event, **data)) + "\n")
            except Exception as exc:
                self.report_failed = True
                self._log("diagnostic_error", dict(operation="write report", error=type(exc).__name__))

    def _error(self, operation, exc):
        detail = dict(operation=operation, error=type(exc).__name__, errno=getattr(exc, "errno", None))
        self._log("diagnostic_error", detail)
        self._write("diagnostic_error", detail)

    def _retain(self, side, path, suffix):
        target = self.directory / side
        copied_pair = True
        try:
            target.mkdir(mode=0o700)
        except OSError as exc:
            self._error(f"create {side}/", exc)
            return path
        for src in (path, Path(str(path) + suffix)):
            dest = target / src.name
            partial = target / (src.name + ".partial")
            try:
                shutil.copyfile(src, partial)
                partial.rename(dest)
                self.retained.append(f"{side}/{src.name}")
            except OSError as exc:
                copied_pair = False
                self._error(f"copy {side}/{src.name}", exc)
                try:
                    partial.unlink(missing_ok=True)
                except OSError as cleanup_error:
                    self._error(f"remove {side}/{partial.name}", cleanup_error)
        return target / path.name if copied_pair else path

    def collect(self, download, local, suffix, fingerprints, deadline):
        a, b = fingerprints
        summary = dict(**self.context, **record_summary(a, b))
        if a.header != b.header:
            summary.update(local_header=a.header.decode(errors="backslashreplace"),
                           remote_header=b.header.decode(errors="backslashreplace"))
        self._log("summary", summary)
        complete = False
        count = 0
        with download:
            remote = Path(download.name) / local.name
            try:
                ROOT.mkdir(mode=0o700, exist_ok=True)
                root = ROOT.lstat()
                if not stat.S_ISDIR(root.st_mode) or root.st_uid != os.getuid() or root.st_mode & 0o077:
                    raise PermissionError("unsafe mismatch directory")
                self.directory.mkdir(mode=0o700)
                try:
                    self.stream = self.report.open("x", encoding="utf-8")
                except OSError as exc:
                    self._error("open report", exc)
                self._write("summary", summary)
                local = self._retain("local", local, suffix)
                remote = self._retain("remote", remote, suffix)
                if a.digest != b.digest:
                    columns = a.header.decode(errors="backslashreplace").split("\t")
                    _check_deadline(deadline)
                    for item in _differences(local, remote, suffix, columns, deadline):
                        _check_deadline(deadline)
                        count += 1
                        self._write("difference", item)
                        if count <= PREVIEW_LIMIT:
                            self._log("difference", item)
                complete = True
            except Exception as exc:
                self._error("collect diagnostics", exc)
            finally:
                end = dict(differences=count, retained=list(self.retained),
                           preview_complete=complete and count <= PREVIEW_LIMIT and not self.preview_clipped,
                           report_complete=complete and self.stream is not None and not self.report_failed)
                self._write("end", end)
                if self.stream is not None:
                    try:
                        self.stream.close()
                    except OSError as exc:
                        self.report_failed = True
                        self._log("diagnostic_error", dict(operation="close report", error=type(exc).__name__))
                end["report_complete"] &= not self.report_failed
                self._log("end", end)
