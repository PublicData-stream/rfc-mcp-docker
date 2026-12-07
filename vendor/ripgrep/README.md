# Ripgrep build lock

This lockfile is generated from the checksum-verified ripgrep 16.0.0
source revision pinned in the Dockerfile. Refresh it with `cargo update`
in an extracted copy of that revision, preserving upstream manifests and
checking the full lockfile with RustSec before building. The Docker build
copies this file over the upstream lock before fetching dependencies and
compiles the worker with its existing frozen, no-default-features build.
