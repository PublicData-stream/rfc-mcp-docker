# 0007 — Exact, token, and relationship queries

Double-quoted text literals match contiguous original bytes case-sensitively. Single-quoted literals use PostgreSQL `pg_catalog.simple` tokenization with every query term required across the RFC. Store only forward typed edges and evaluate inverse operators by reversing lookup direction. Missing evidence yields UNKNOWN. A negated predicate only includes a document when the evidence can establish the absence.

Use deterministic ICU `und` on the UTF-8 database for Unicode text behavior. Keep RFC keyset ordering numeric. Check the collation version and representative token, trigram, and sort behavior before any PostgreSQL image or ICU upgrade.

RFC `status::"VALUE"` is categorical rather than textual: compare the
entire current status from the pinned generation, trimming ASCII spaces
and folding ASCII case with deterministic C collation. Reject decoded
labels over 128 bytes, blank labels, controls, non-ASCII, and
single-quoted literals. Preserve internal spaces and printable punctuation,
and accept unrecognized nonempty labels. Missing or blank metadata is
UNKNOWN; an explicit nonmatching label is FALSE. Metadata uncertainty has its own page-local
`coverage.unknown_metadata` count (including masked UNKNOWN and zero)
for status queries, with `incomplete_metadata` when nonzero. Legacy queries
omit the new field. Preserve existing query fingerprints and cursor semantics.
