"""Compare the validator's submitted score with the other caller's output."""
import asyncio
import tempfile
from contextvars import ContextVar
from pathlib import Path

import bittensor as bt

from utils import scoring_version as versions
from utils.scoring import AdvancedScorer, difficulty_class_counts, parse_happy_vcf
from utils.weight_tracking import ROUND_SCORE_TOLERANCE


# The caller worker inherits the submitting validator task's context.
active_score_comparison = ContextVar("chsdk_score_comparison", default=None)


def start_score_comparison(round_id, miner):
    comparison = ScoreComparison(round_id, miner)
    comparison.token = active_score_comparison.set(comparison)
    return comparison


def ranking_scores_match(local, remote):
    # ScoreTracker ranks positive scores with this absolute tie tolerance.
    return (local > 0) == (remote > 0) and abs(local - remote) <= ROUND_SCORE_TOLERANCE


class ScoreUnavailable(Exception):
    """The selected scoring version could not assign a valid score."""


def _final_score(metrics, query, truth, version, valid_round_score, zero_input_fingerprint, source):
    """Mirror the validator's version dispatch; AdvancedScorer owns both formulas."""
    if metrics is None:
        raise ScoreUnavailable(f"{source} hap.py returned no valid metrics")
    if version == versions.V1:
        advanced = AdvancedScorer.compute_advanced_score(metrics)
    elif version == versions.V2:
        annotated = query.parent / f"happy_{query.stem}.vcf.gz"
        records = parse_happy_vcf(str(annotated), truth_vcf_path=str(truth)) if annotated.exists() else None
        if not records:
            raise ScoreUnavailable(f"{source} hap.py variant records unavailable for v2")
        advanced = AdvancedScorer.compute_score_v2(metrics, difficulty_class_counts(records))
    else:
        raise ScoreUnavailable(f"unsupported CH comparison scoring version {version}")
    if advanced is None:
        raise ScoreUnavailable(f"{source} {version} score unavailable")
    final = valid_round_score(advanced / 100.0, label=f"{source} score for {query.name}", allow_zero=True)
    if final is None:
        raise ScoreUnavailable(f"invalid {source} combined_final")
    if zero_input_fingerprint(metrics, final):
        raise ScoreUnavailable(f"{source} AdvancedScorer all-zero-input fingerprint")
    return final


class ScoreComparison:
    def __init__(self, round_id, miner):
        self.round_id = round_id
        self.miner = miner
        self.remote_primary = False
        # The validator writes its locally computed score here, even when it scored a CH output.
        self.local_score = self.scoring_version = None
        self.caller = self.attempt = self.job = None
        self.directory = self.query = None
        self.local_reason = "local VCF scoring produced no valid score"
        self.remote_reason = "remote output unavailable"
        self.vcf = "unavailable"
        self.vcf_summary = None
        self.report = None
        self.report_mismatch = None

    def keep_file(self, source, output):
        # The debug worker owns the download and may outlive its deadline.
        # Link each completed transfer while it is available. An interrupted
        # index transfer still leaves a complete VCF for the scorer to try.
        try:
            if source.name == output.name:
                self.directory = tempfile.TemporaryDirectory(prefix="minos-chsdk-score-", dir=source.parent.parent)
                query = Path(self.directory.name) / source.name
                query.hardlink_to(source)
                self.query = query
            elif self.query is not None:
                (self.query.parent / source.name).hardlink_to(source)
        except OSError as exc:
            self.remote_reason = f"preparing {source.name} for scoring failed ({type(exc).__name__})"
            bt.logging.warning(f"CHSDK attempt={self.attempt} {self.remote_reason}")

    async def finish(self, validator, truth, reference, sdf, bed, region, mutations,
                     valid_round_score, zero_input_fingerprint):
        active_score_comparison.reset(self.token)
        if self.attempt is None:
            return
        source = "local" if self.remote_primary else "remote"

        def cleanup(directory):
            try:
                directory.cleanup()
            except OSError as exc:
                bt.logging.warning(f"CHSDK score directory cleanup failed attempt={self.attempt}: {exc}")

        def measure(directory):
            # A cancelled waiter must leave the directory to the scoring thread.
            try:
                metrics = validator.happy_scorer.score_vcf(
                    truth_vcf=str(truth), query_vcf=str(self.query), reference_fasta=str(reference),
                    confident_bed=str(bed) if bed and bed.exists() else None, region=region,
                    reference_sdf=str(sdf) if sdf.exists() else None,
                    mutations_vcf=str(mutations) if mutations else None,
                )
                return _final_score(metrics, self.query, truth, self.scoring_version,
                                    valid_round_score, zero_input_fingerprint, source)
            finally:
                cleanup(directory)

        primary = self.local_score
        secondary = None
        reason = self.local_reason if self.remote_primary else self.remote_reason
        try:
            if self.scoring_version is None:
                self.scoring_version = await validator._scoring_version(self.round_id)
            if asyncio.current_task().cancelling():
                reason = "scoring cancelled"
            elif self.query is not None:
                directory, self.directory = self.directory, None
                secondary = await asyncio.to_thread(measure, directory)
                reason = ""
        except asyncio.CancelledError:
            reason = f"{source} scoring cancelled"
            raise
        except ScoreUnavailable as exc:
            reason = str(exc)
        except Exception as exc:
            reason = f"{source} scoring failed ({type(exc).__name__})"
        finally:
            # Reports always express remote minus local, regardless of which score was submitted.
            if self.remote_primary:
                local, remote = secondary, primary
            else:
                local, remote = primary, secondary
            difference = None
            verdict = "unavailable"
            if local is not None and remote is not None:
                difference = remote - local
                verdict = "match" if ranking_scores_match(local, remote) else "mismatch"
                reason = "scores compared"
            elif primary is None:
                primary_reason = self.remote_reason if self.remote_primary else self.local_reason
                reason = f"{primary_reason}; {reason}" if reason else primary_reason
            report = f" report={self.report}" if self.report else ""
            bt.logging.info(
                f"{self.caller} comparison round={self.round_id} miner={self.miner} attempt={self.attempt} "
                f"job={self.job} scoring_version={self.scoring_version} local_score={local} remote_score={remote} "
                f"difference={difference} score_comparison={verdict} vcf_comparison={self.vcf} "
                f"result={verdict} reason={reason}{report}"
            )
            if self.directory is not None:
                cleanup(self.directory)

        if verdict == "mismatch" and self.report_mismatch is not None:
            details = {
                "reason": "Minos SN107 combined_final score mismatch",
                "round_id": self.round_id,
                "caller": self.caller,
                "attempt": self.attempt,
                "scoring_version": self.scoring_version,
                "local_score": local,
                "remote_score": remote,
                "difference": difference,
                "positive_score_tolerance": ROUND_SCORE_TOLERANCE,
                "vcf_comparison": self.vcf,
            }
            if self.vcf_summary is not None:
                details["vcf"] = self.vcf_summary
            try:
                self.report_mismatch(details)
            except Exception as exc:
                bt.logging.warning(f"CHSDK external report scheduling failed job={self.job} error={type(exc).__name__}")
