"""Identify primary caller commands and adapt their file arguments to HTTP volumes."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .bcftools import Pipeline


@dataclass(frozen=True)
class Caller:
    name: str
    reads: Path
    reference: Path
    output: Path
    region: str
    index_suffix: str
    worker_args: list[str]

    @property
    def miner(self):
        return self.output.name.removeprefix("miner_").removesuffix(".vcf.gz")


def primary_caller(spec, pipeline: Pipeline | None) -> Caller | None:
    args = list(spec.args)
    if (spec.docker_image.startswith("broadinstitute/gatk:")
            and args[:2] == ["gatk", "--java-options"] and args[3:4] == ["HaplotypeCaller"]):
        def translate(flag, directory):
            index = args.index(flag) + 1
            path = Path(args[index])
            args[index] = f"{directory}/{path.name}"
            return path

        reads = translate("-I", "/volume/data")
        reference = translate("-R", "/volume/reference")
        output = translate("-O", "/output")
        return Caller("GATK", reads, reference, output, args[args.index("-L") + 1], ".tbi", args)

    if (spec.docker_image == "google/deepvariant:1.5.0"
            and args[:1] == ["/opt/deepvariant/bin/run_deepvariant"]):
        # The template uses --flag=value, including comma-separated stage options.
        flags = dict(arg.split("=", 1) for arg in args[1:] if "=" in arg)
        reads, reference = Path(flags["--reads"]), Path(flags["--ref"])
        args[args.index(f"--reads={reads}")] = f"--reads=/volume/data/{reads.name}"
        args[args.index(f"--ref={reference}")] = f"--ref=/volume/reference/{reference.name}"
        return Caller("DeepVariant", reads, reference, Path(flags["--output_vcf"]), flags["--regions"],
                      ".tbi", args)

    if (pipeline is not None and spec.docker_image == "quay.io/biocontainers/bcftools:1.20--h8b25389_0"
            and args == ["sh", "-lc", pipeline.script()]):
        args[-1] = pipeline.script("/volume/data", "/volume/reference")
        return Caller("BCFtools", Path("/data") / pipeline.bam, Path("/ref") / pipeline.reference,
                      Path("/output") / pipeline.output, pipeline.region, ".csi", args)
    return None
