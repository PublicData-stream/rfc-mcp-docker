//! Fixed Draft origins, transport bounds, and private rsync staging.

use crate::{
    audit::transfer::confined_command,
    egress,
    inventory::read_bounded,
    shutdown::Shutdown,
    upstream::{ProcessGroup, Upstream, retry_after},
};
use reqwest::{Client, StatusCode, Url, header};
use rfc_storage::postgres::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Read},
    net::{IpAddr, SocketAddr},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::time::Instant;

pub(super) const ARCHIVE: &str = "www.ietf.org";
pub(super) const TRACKER: &str = "datatracker.ietf.org";
const RSYNC: &str = "rsync.ietf.org";
pub(super) const FILE_LIMIT: u64 = 8 * 1024 * 1024;
const LIST_LIMIT: u64 = 128 * 1024 * 1024;

pub(super) struct Capture {
    pub status: StatusCode,
    pub media: String,
    pub body: Vec<u8>,
    pub retry: Option<Duration>,
}

async fn addresses(host: &str, port: u16, stop: &Shutdown) -> Result<Vec<SocketAddr>> {
    let items = stop
        .until(Instant::now() + Duration::from_secs(5), async {
            Ok(tokio::net::lookup_host((host, port))
                .await?
                .collect::<BTreeSet<_>>())
        })
        .await?;
    if items.is_empty() || items.len() > 32 || items.iter().any(|addr| !public(addr.ip())) {
        return Err("Draft origin resolved outside the public address allowlist".into());
    }
    Ok(items.into_iter().collect())
}

fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 0, 0 | 2)
                    | (192, 88, 99)
                    | (192, 168, _)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            )
        }
        IpAddr::V6(ip) => {
            let [a, b, ..] = ip.segments();
            (0x2000..=0x3fff).contains(&a)
                && !(a == 0x2001 && (b <= 0x01ff || b == 0x0db8))
                && a != 0x2002
                && a != 0x3fff
        }
    }
}

pub(super) async fn https(
    upstream: &Upstream,
    url: Url,
    limit: u64,
    stop: &Shutdown,
) -> Result<Capture> {
    let host = url.host_str().ok_or("Draft HTTPS host is missing")?;
    if url.scheme() != "https"
        || !matches!(host, ARCHIVE | TRACKER)
        || url.port_or_known_default() != Some(443)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("invalid Draft HTTPS origin".into());
    }
    #[cfg(feature = "phase3-fixtures")]
    if upstream.is_fixture() {
        let mut fixture = Url::parse("https://fixtures:8443")?;
        fixture.set_path(url.path());
        fixture.set_query(url.query());
        let client = Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(Duration::from_secs(30))
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
                "/phase2/ca.crt",
            )?)?)
            .build()?;
        return capture(upstream, client, fixture, limit, stop).await;
    }
    let ports = addresses(host, 443, stop).await?;
    let client = Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(30))
        .resolve_to_addrs(host, &ports)
        .user_agent("rfc-mcp-docker-sync Internet-Draft discovery")
        .build()?;
    capture(upstream, client, url, limit, stop).await
}

async fn capture(
    upstream: &Upstream,
    client: Client,
    url: Url,
    limit: u64,
    stop: &Shutdown,
) -> Result<Capture> {
    let request = client
        .get(url)
        .header(header::ACCEPT_ENCODING, "identity")
        .header(header::CACHE_CONTROL, "no-cache")
        .build()?;
    let (mut response, _permit) = upstream.draft_response(&client, request, stop).await?;
    let status = response.status();
    let retry = retry_after(response.headers(), SystemTime::now())
        .or_else(|| matches!(status.as_u16(), 429 | 503).then_some(Duration::from_secs(300)));
    let media = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let mut body = Vec::new();
    if status == StatusCode::OK && retry.is_none() {
        if response
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|v| v != "identity")
            || response
                .content_length()
                .is_some_and(|length| length > limit)
        {
            return Err("Draft HTTPS encoding or content length is outside bounds".into());
        }
        stop.until(Instant::now() + Duration::from_secs(30), async {
            while let Some(chunk) = response.chunk().await? {
                if body.len().saturating_add(chunk.len()) as u64 > limit {
                    return Err("Draft HTTPS body exceeds its reserved byte limit".into());
                }
                body.extend_from_slice(&chunk);
            }
            Ok(())
        })
        .await?;
    }
    Ok(Capture {
        status,
        media,
        body,
        retry,
    })
}

struct Scratch(PathBuf);

impl Scratch {
    fn open() -> Result<Self> {
        egress::private_root()?;
        let root = Path::new(egress::ROOT).join("draft-transfer");
        match fs::symlink_metadata(&root) {
            Ok(info) if info.is_dir() && info.mode() & 0o777 == 0o700 => fs::remove_dir_all(&root)?,
            Ok(_) => return Err("invalid Draft transfer directory".into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
        fs::DirBuilder::new().mode(0o700).create(&root)?;
        Ok(Self(root))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn sweep() -> Result<()> {
    let scratch = Scratch::open()?;
    fs::remove_dir(&scratch.0)?;
    Ok(())
}

async fn rsync(
    upstream: &Upstream,
    filename: Option<&str>,
    limit: u64,
    stop: &Shutdown,
) -> Result<Vec<u8>> {
    let module = if cfg!(feature = "phase3-fixtures") && upstream.is_fixture() {
        "rsync://fixtures:8873/id-archive/".to_owned()
    } else {
        official_module(stop).await?
    };
    let scratch = Scratch::open()?;
    let mut command = confined_command(&scratch.0, filename.is_some(), limit)?;
    if let Some(filename) = filename {
        command
            .args(["--protect-args", &format!("--max-size={limit}"), "--"])
            .arg(format!("{module}{filename}"))
            .arg(".");
    } else {
        command
            .args([
                "--list-only",
                "--dirs",
                "--links",
                "--specials",
                "--devices",
                "--",
            ])
            .arg(module);
    }
    let mut child = command.spawn()?;
    let mut group = ProcessGroup(child.id().map(i32::try_from).transpose()?);
    let stdout = child.stdout.take().ok_or("Draft rsync stdout missing")?;
    let stderr = child.stderr.take().ok_or("Draft rsync stderr missing")?;
    let deadline = Instant::now() + Duration::from_secs(if filename.is_some() { 30 } else { 180 });
    let result = stop
        .until(deadline, async {
            let stdout_limit = if filename.is_some() {
                64 * 1024
            } else {
                LIST_LIMIT
            };
            let (out, _, status) = tokio::try_join!(
                read_bounded(stdout, stdout_limit),
                read_bounded(stderr, 64 * 1024),
                async { Ok(child.wait().await?) }
            )?;
            if !status.success() {
                return Err("Draft rsync exited unsuccessfully".into());
            }
            Ok(out)
        })
        .await;
    if result.is_err() {
        group.kill();
        let _ = child.wait().await;
    } else {
        group.0 = None;
    }
    let out = result?;
    let Some(filename) = filename else {
        return Ok(out);
    };
    let input = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(scratch.0.join(filename))?;
    let info = input.metadata()?;
    if !info.is_file()
        || info.nlink() != 1
        || info.len() == 0
        || info.len() > limit
        || fs::read_dir(&scratch.0)?.count() != 1
    {
        return Err("Draft rsync capture is not the expected bounded regular file".into());
    }
    let mut bytes = Vec::new();
    input.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != info.len() {
        return Err("Draft rsync file changed while reading".into());
    }
    Ok(bytes)
}

async fn official_module(stop: &Shutdown) -> Result<String> {
    let addrs = addresses(RSYNC, 873, stop).await?;
    let peer = addrs
        .iter()
        .find(|addr| addr.is_ipv4())
        .unwrap_or(&addrs[0]);
    let host = match peer.ip() {
        IpAddr::V4(ip) => ip.to_string(),
        IpAddr::V6(ip) => format!("[{ip}]"),
    };
    Ok(format!("rsync://{host}/id-archive/"))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(super) struct Entry {
    pub size: u64,
    mtime: String,
}

pub(super) fn inventory_diagnostic(
    error: &(dyn std::error::Error + Send + Sync + 'static),
) -> &'static str {
    match error.to_string().as_str() {
        "Draft origin resolved outside the public address allowlist" => {
            "unexpected_dns_destination"
        }
        "Draft rsync exited unsuccessfully" => "rsync_exit",
        "invalid Draft inventory row"
        | "incomplete Draft inventory row"
        | "invalid Draft listing attributes"
        | "Draft inventory has an unexpected directory"
        | "ambiguous or nonregular selected Draft filename"
        | "Draft inventory is truncated or missing its root" => "invalid_listing",
        "rsync inventory output exceeds byte limit" => "listing_output_limit",
        _ if error.is::<io::Error>() => "transport_or_filesystem",
        _ => "listing_rejected",
    }
}

pub(super) async fn listing(
    upstream: &Upstream,
    names: &BTreeMap<String, String>,
    stop: &Shutdown,
) -> Result<BTreeMap<String, Entry>> {
    let data = rsync(upstream, None, FILE_LIMIT, stop).await?;
    inventory(&data, Some(names))
}

pub(super) async fn archive_listing(
    upstream: &Upstream,
    stop: &Shutdown,
) -> Result<BTreeMap<String, Entry>> {
    let data = rsync(upstream, None, FILE_LIMIT, stop).await?;
    inventory(&data, None)
}

fn inventory(
    data: &[u8],
    names: Option<&BTreeMap<String, String>>,
) -> Result<BTreeMap<String, Entry>> {
    let mut selected = BTreeMap::new();
    let mut root = false;
    for row in data
        .strip_suffix(b"\n")
        .unwrap_or(data)
        .split(|b| *b == b'\n')
    {
        let row = std::str::from_utf8(row)?;
        if row.len() > 1024 || row.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
            return Err("invalid Draft inventory row".into());
        }
        let mut fields = row.split_ascii_whitespace();
        let (Some(mode), Some(size), Some(day), Some(clock), Some(name)) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err("incomplete Draft inventory row".into());
        };
        let size: u64 = size.replace(',', "").parse()?;
        if mode.len() != 10
            || !clock.bytes().all(|b| b.is_ascii_digit() || b == b':')
            || !day.bytes().all(|b| b.is_ascii_digit() || b == b'/')
            || day.len() != 10
            || clock.len() != 8
        {
            return Err("invalid Draft listing attributes".into());
        }
        if mode.starts_with('d') {
            if name != "." || root || fields.next().is_some() {
                return Err("Draft inventory has an unexpected directory".into());
            }
            root = true;
        } else if let Some(expected) = match names {
            Some(names) => names.get(name).map(String::as_str),
            None => (name.starts_with("draft-")
                && (name.ends_with(".txt") || name.ends_with(".xml")))
            .then_some(name),
        } && (expected != name
            || !mode.starts_with('-')
            || fields.next().is_some()
            || selected
                .insert(
                    name.to_owned(),
                    Entry {
                        size,
                        mtime: format!("{day} {clock}"),
                    },
                )
                .is_some())
        {
            return Err("ambiguous or nonregular selected Draft filename".into());
        }
    }
    if !root || !data.ends_with(b"\n") {
        return Err("Draft inventory is truncated or missing its root".into());
    }
    Ok(selected)
}

pub(super) async fn peer(
    upstream: &Upstream,
    filename: &str,
    limit: u64,
    stop: &Shutdown,
) -> Result<Vec<u8>> {
    rsync(upstream, Some(filename), limit, stop).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inventory_rejects_duplicates_alias_collisions_and_truncation() {
        let root = "drwxr-xr-x 0 2026/12/01 00:00:00 .\n";
        let line = "-rw-r--r-- 42 2026/12/01 00:00:00 draft-example-00.txt\n";
        let names =
            BTreeMap::from([("draft-example-00.txt".into(), "draft-example-00.txt".into())]);
        assert_eq!(
            inventory(format!("{root}{line}").as_bytes(), Some(&names)).unwrap()["draft-example-00.txt"]
                .size,
            42
        );
        assert!(inventory(format!("{root}{line}{line}").as_bytes(), Some(&names)).is_err());
        assert!(
            inventory(
                format!("{root}{}", line.trim_end()).as_bytes(),
                Some(&names)
            )
            .is_err()
        );
        let alias =
            BTreeMap::from([("draft-example-00.txt".into(), "draft-Example-00.txt".into())]);
        assert!(inventory(format!("{root}{line}").as_bytes(), Some(&alias)).is_err());
    }

    #[test]
    fn destinations_exclude_private_and_special_use_ranges() {
        for address in [
            "127.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "2001:db8::1",
            "::ffff:8.8.8.8",
            "fd00::1",
        ] {
            assert!(!public(address.parse().unwrap()));
        }
        assert!(public("8.8.8.8".parse().unwrap()));
        assert!(public("2600::1".parse().unwrap()));
    }
}
