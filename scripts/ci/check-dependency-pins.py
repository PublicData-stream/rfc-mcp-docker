#!/usr/bin/env python3
"""Check synchronized dependency pins and the PostgreSQL import major."""
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[2]


def read(path):
    return (ROOT / path).read_text()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def match(pattern, text):
    result = re.search(pattern, text, re.MULTILINE)
    require(result is not None, f"missing pin: {pattern}")
    return result.group(1)


def check():
    compiler = tomllib.loads(read("rust-toolchain.toml"))["toolchain"]["channel"]
    workspace = tomllib.loads(read("Cargo.toml"))["workspace"]["package"]["rust-version"]
    require(workspace == compiler, "workspace Rust version differs from toolchain")
    dockerfile = read("Dockerfile")
    builds = [match(rf"^FROM (docker\.io/library/rust:{re.escape(compiler)}-alpine[\d.]+@sha256:[a-f0-9]{{64}}) AS {stage}$",
                    dockerfile) for stage in ("build", "ripgrep")]
    require(builds[0] == builds[1], "Rust build pins differ")
    postgres = match(r"^FROM (docker\.io/library/postgres:19\.[\d.]+-alpine[\d.]+@sha256:[a-f0-9]{64}) AS maintenance$", dockerfile)
    match(r"^FROM (docker\.io/library/postgres:18\.[\d.]+-alpine[\d.]+@sha256:[a-f0-9]{64}) AS postgres18$", dockerfile)
    for path in ("compose.yml", "scripts/phase0/compose.yml", "scripts/phase1/compose.yml"):
        require(match(r"^    image: (docker\.io/library/postgres:\S+)$", read(path)) == postgres,
                f"PostgreSQL 19 pin differs in {path}")
    buildkit = [match(r"(moby/buildkit:v[\d.]+@sha256:[a-f0-9]{64})", read(path))
                for path in (".github/workflows/docker-e2e.yml", ".github/workflows/publish-images.yml")]
    require(buildkit[0] == buildkit[1], "BuildKit pins differ")
    phase8, release = [read(path) for path in ("scripts/phase8/audit.sh", "scripts/ci/audit-release-images.sh")]
    for pattern in (r"^scanner_version=([\d.]+)$", r"^\s*checksum=([a-f0-9]{64})$"):
        require(match(pattern, phase8) == match(pattern, release), "Trivy pin differs")
    require("COPY vendor/ripgrep/Cargo.lock Cargo.lock" in dockerfile, "missing worker lock overlay")


if __name__ == "__main__":
    check()
    print("Dependency pins agree")
