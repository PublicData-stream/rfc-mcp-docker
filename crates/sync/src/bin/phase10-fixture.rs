use rfc_core::{
    BlobDigest, ByteRange, Coverage, DraftFormat, DraftRevisionId, GenerationId, RfcNumber,
};
use rfc_mcp_docker_sync::{
    Maintenance,
    draft::{
        self, ArchiveState, Artifact, Candidate, Endpoint, Evidence, Lifecycle, Link, LinkKind,
        Revision,
    },
    maintain_drafts,
};
use rfc_storage::{
    draft::{DraftManifest, DraftReadGuard},
    postgres::{Result, RuntimeRole, connect},
};
use std::time::{SystemTime, UNIX_EPOCH};

const OLD: &[u8] = b"old test Draft\r\n\x0c\xff\n";
const NEW: &[u8] = b"corrected test Draft\r\n\x0c\xff\n";
const ID: &str = "draft-test-phase10-lifecycle-00";

fn generation(value: &str) -> Result<GenerationId> {
    GenerationId::new(value.parse()?).ok_or_else(|| "invalid fixture generation".into())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [command, revisions @ ..] if command == "acquire-drafts" => {
            rfc_mcp_docker_sync::draft_acquisition::fixture(revisions, false).await?;
        }
        [command] if command == "qualify-official-drafts" => {
            let revisions = [
                "draft-ietf-quic-transport-34",
                "draft-ietf-6lo-schc-15dot4-15",
            ]
            .map(str::to_owned);
            rfc_mcp_docker_sync::draft_acquisition::fixture(&revisions, true).await?;
        }
        [command, args @ ..] if command == "acquisition" => {
            rfc_mcp_docker_sync::draft_acquisition::command(args).await?;
        }
        [command, expected, variant, extra @ ..] if command == "stage" => {
            println!("{}", stage(expected.parse()?, variant, extra).await?.get());
        }
        [command, id, expected] if command == "publish" || command == "rollback" => {
            println!(
                "{}",
                draft::promote(generation(id)?, expected.parse()?, command == "rollback").await?
            );
        }
        [command, id, length] if command == "read" => {
            let mut db = connect(RuntimeRole::Sync).await?;
            let guard = DraftReadGuard::pinned(&mut db, generation(id)?).await?;
            let range = ByteRange::new(0, length.parse()?).ok_or("invalid fixture byte range")?;
            let bytes = guard
                .read_range(
                    &DraftRevisionId::new(ID).unwrap(),
                    DraftFormat::Txt,
                    range,
                    16_777_216,
                )
                .await?;
            rfc_storage::fixture_boundary("draft_reader_guarded");
            println!("{}", serde_json::to_string(&bytes)?);
        }
        [command, id] if command == "verify" => {
            let db = connect(RuntimeRole::Sync).await?;
            println!(
                "{}",
                DraftManifest::verify_stored(&db, generation(id)?)
                    .await?
                    .digest
            );
        }
        [command] if command == "gc" => maintain_drafts(Maintenance::Collect).await?,
        [command] if command == "recover" => maintain_drafts(Maintenance::Recover).await?,
        [command, id] if command == "discard" => {
            maintain_drafts(Maintenance::Discard(generation(id)?)).await?
        }
        _ => return Err("invalid phase 10 fixture arguments".into()),
    }
    Ok(())
}

async fn stage(expected: i64, variant: &str, extra: &[String]) -> Result<GenerationId> {
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros())?;
    let evidence = |locator| Evidence {
        locator,
        observed_us: now,
    };
    let file;
    let (https, rsync, correction) = match (variant, extra) {
        ("old" | "metadata" | "expired", []) => (OLD, OLD, None),
        ("unreviewed", []) => (NEW, NEW, None),
        ("corrected", []) => (
            NEW,
            NEW,
            Some((BlobDigest::hash(OLD), evidence("fixture:correction"))),
        ),
        ("mismatch", []) => (OLD, NEW, None),
        ("file", [path]) => {
            file = std::fs::read(path)?;
            (file.as_slice(), file.as_slice(), None)
        }
        _ => return Err("invalid Draft fixture variant".into()),
    };
    let id = DraftRevisionId::new(ID).unwrap();
    let artifacts = if variant == "metadata" {
        Vec::new()
    } else {
        let (observed_us, expires_us) = if variant == "expired" {
            (now - 2_000_000, now - 1_000_000)
        } else {
            (now, now + 600_000_000)
        };
        vec![Artifact {
            format: DraftFormat::Txt,
            https,
            rsync,
            observed_us,
            expires_us,
            rights_evidence: evidence("fixture:rights-unresolved"),
            correction,
        }]
    };
    draft::stage(Candidate {
        expected_sequence: expected,
        inventory: evidence("fixture:archive-inventory"),
        coverage: Coverage::Partial,
        revisions: vec![Revision {
            id: id.clone(),
            series_tracker: evidence("fixture:tracker-series"),
            tracker: evidence("fixture:tracker-revision"),
            submission: Some((845_000_000_000_000, evidence("fixture:submission"))),
            lifecycle: Lifecycle {
                latest_known: Some(true),
                ..Lifecycle::default()
            },
            archive: if variant == "metadata" {
                ArchiveState::Unknown
            } else {
                ArchiveState::Available
            },
            archive_evidence: Some(evidence("fixture:archive-availability")),
            artifacts,
        }],
        links: vec![Link {
            source: id.name(),
            source_revision: Some(&id),
            kind: LinkKind::Normative,
            target: Endpoint::Rfc(RfcNumber::new(2119).unwrap()),
            resolved: false,
            evidence: evidence("fixture:reference"),
        }],
    })
    .await
}
