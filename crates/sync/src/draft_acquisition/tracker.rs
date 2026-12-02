//! Bounded, repeatable Datatracker observations for a named sample.

use super::source::TRACKER;
use reqwest::Url;
use rfc_core::{DraftName, DraftRevision, DraftRevisionId, RfcNumber};
use rfc_storage::postgres::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const LIMIT: usize = 25;
const PAGE_CAP: usize = 4;
const FACETS: [&str; 5] = ["document", "state", "docevent", "outgoing", "incoming"];
pub(super) const BODY_LIMIT: u64 = 256 * 1024;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Tracker {
    facet: usize,
    second_pass: bool,
    expected: Vec<String>,
    offset: usize,
    total: Option<usize>,
    last_id: Option<i64>,
    pub outcomes: Vec<Value>,
    facts: Vec<Value>,
    pub incomplete: bool,
}

#[derive(Serialize)]
pub(super) struct Submission<'a> {
    pub document: &'a str,
    pub event: Option<&'a str>,
    pub time: &'a str,
    pub stream: Option<&'a str>,
}

impl Tracker {
    pub fn url(&self, revisions: &[DraftRevisionId]) -> Result<Option<Url>> {
        let Some(facet) = FACETS.get(self.facet) else {
            return Ok(None);
        };
        let names: BTreeSet<_> = revisions.iter().map(|id| id.name().as_str()).collect();
        let names = names.into_iter().collect::<Vec<_>>().join(",");
        let resource = match *facet {
            "outgoing" | "incoming" => "relateddocument",
            other => other,
        };
        let mut url = Url::parse(&format!("https://{TRACKER}/api/v1/doc/{resource}/"))?;
        let mut query = url.query_pairs_mut();
        query
            .append_pair("format", "json")
            .append_pair("limit", &LIMIT.to_string())
            .append_pair("offset", &self.offset.to_string());
        if *facet == "state" {
            query.append_pair("type__slug__in", "draft");
        } else {
            query.append_pair("order_by", "id");
            match *facet {
                "document" => {
                    query
                        .append_pair("type", "draft")
                        .append_pair("name__in", &names);
                }
                "docevent" => {
                    query
                        .append_pair("type", "new_revision")
                        .append_pair("doc__name__in", &names);
                }
                "outgoing" => {
                    query
                        .append_pair("source__name__in", &names)
                        .append_pair("relationship__in", "replaces,became_rfc");
                }
                "incoming" => {
                    query
                        .append_pair("target__name__in", &names)
                        .append_pair("relationship__in", "replaces,became_rfc");
                }
                _ => unreachable!(),
            }
        }
        drop(query);
        Ok(Some(url))
    }

    pub fn fail(&mut self, reason: &str) {
        self.incomplete = true;
        self.finish(json!({"coverage":"incomplete","reason":reason}));
    }

    fn finish(&mut self, outcome: Value) {
        self.outcomes
            .push(json!({"facet": FACETS[self.facet], "observation": outcome}));
        self.facet += 1;
        self.offset = 0;
        self.total = None;
        self.last_id = None;
        self.expected.clear();
        self.facts.clear();
        self.second_pass = false;
    }

    pub fn accept(&mut self, url: &Url, body: &[u8]) {
        if self.page(url, body).is_err() {
            self.fail("invalid_drifting_or_over_budget_page");
        }
    }

    fn page(&mut self, url: &Url, body: &[u8]) -> Result<()> {
        let page: Value = serde_json::from_slice(body)?;
        let rows = page["objects"]
            .as_array()
            .ok_or("missing Datatracker rows")?;
        let meta = &page["meta"];
        let total = usize::try_from(meta["total_count"].as_u64().ok_or("missing result count")?)?;
        let facet = FACETS[self.facet];
        let page_index = self.offset / LIMIT;
        if total > PAGE_CAP * LIMIT
            || self.total.is_some_and(|prior| prior != total)
            || meta["offset"].as_u64() != Some(self.offset as u64)
            || meta["limit"].as_u64() != Some(LIMIT as u64)
            || rows.len() != total.saturating_sub(self.offset).min(LIMIT)
        {
            return Err("Datatracker page outside its expected window".into());
        }
        self.total = Some(total);
        let mut states = BTreeSet::new();
        for row in rows {
            if facet == "state" {
                let slug = row["slug"].as_str().ok_or("missing state slug")?;
                if total > LIMIT || !states.insert(slug) {
                    return Err("ambiguous Datatracker state order".into());
                }
            } else {
                let id = row["id"]
                    .as_i64()
                    .filter(|id| *id > 0)
                    .ok_or("missing numeric ID")?;
                if self.last_id.is_some_and(|previous| id <= previous) {
                    return Err("unstable Datatracker row order".into());
                }
                self.last_id = Some(id);
            }
        }
        let row_digest = blake3::hash(&serde_json::to_vec(rows)?)
            .to_hex()
            .to_string();
        if self.second_pass {
            if self.expected.get(page_index) != Some(&row_digest) {
                return Err("Datatracker page changed on recheck".into());
            }
        } else {
            self.expected.push(row_digest);
            let fields: &[&str] = match facet {
                "document" => &[
                    "id",
                    "name",
                    "rev",
                    "states",
                    "stream",
                    "title",
                    "resource_uri",
                ],
                "state" => &["slug", "type", "resource_uri"],
                "docevent" => &["id", "doc", "rev", "time", "type", "resource_uri"],
                _ => &["id", "source", "target", "relationship", "resource_uri"],
            };
            for row in rows {
                let mut fact = serde_json::Map::new();
                for key in fields {
                    let value = row[*key].clone();
                    if serde_json::to_vec(&value)?.len() > 512 {
                        return Err("oversized Datatracker metadata field".into());
                    }
                    fact.insert((*key).to_owned(), value);
                }
                self.facts.push(Value::Object(fact));
            }
            if serde_json::to_vec(&self.facts)?.len() > 64 * 1024 {
                return Err("Datatracker facts exceed the window budget".into());
            }
        }
        if self.offset + rows.len() < total {
            let next = meta["next"].as_str().ok_or("missing next page")?;
            if !valid_next(url, next, self.offset + LIMIT)? {
                return Err("Datatracker next link changes the query".into());
            }
            self.offset += LIMIT;
        } else if !meta["next"].is_null() {
            return Err("unexpected Datatracker next page".into());
        } else if self.second_pass {
            if self.expected.len() != page_index + 1 {
                return Err("Datatracker page count changed on recheck".into());
            }
            let coverage = json!({
                "coverage": "stable_window",
                "query": url.path(),
                "count": total,
                "watermark": self.last_id,
                "page_digests": self.expected,
                "facts": self.facts,
            });
            self.finish(coverage);
        } else {
            self.second_pass = true;
            self.offset = 0;
            self.last_id = None;
        }
        Ok(())
    }

    pub(super) fn known_revisions(&self) -> BTreeSet<DraftRevisionId> {
        let docs: BTreeMap<_, _> = self
            .facts_for("document")
            .iter()
            .filter_map(|row| Some((row["resource_uri"].as_str()?, row["name"].as_str()?)))
            .collect();
        self.facts_for("docevent")
            .iter()
            .filter_map(|row| {
                let name = docs.get(row["doc"].as_str()?)?;
                let id = DraftRevisionId::new(&format!("{name}-{}", row["rev"].as_str()?))?;
                self.has_submission(&id).then_some(id)
            })
            .collect()
    }

    pub fn has_submission(&self, id: &DraftRevisionId) -> bool {
        self.submission(id).is_some()
    }

    pub fn submission(&self, id: &DraftRevisionId) -> Option<Submission<'_>> {
        let mut docs = self
            .facts_for("document")
            .iter()
            .filter(|doc| doc["name"] == id.name().as_str());
        let document = docs.next()?;
        let document_uri = document["resource_uri"].as_str()?;
        if docs.next().is_some() {
            return None;
        }
        let revision = id.revision().to_string();
        let mut events = self.facts_for("docevent").iter().filter(|event| {
            event["doc"] == document_uri
                && event["rev"] == revision
                && event["type"] == "new_revision"
        });
        let event = events.next()?;
        let time = event["time"].as_str()?;
        let date = time.get(..10)?;
        let clock = time.get(11..19)?;
        let utc = time.strip_suffix('Z')?;
        let tail = utc.get(19..)?;
        if events.next().is_some()
            || time.as_bytes().get(10) != Some(&b'T')
            || !(tail.is_empty()
                || tail.strip_prefix('.').is_some_and(|fraction| {
                    !fraction.is_empty()
                        && fraction.len() <= 6
                        && fraction.bytes().all(|b| b.is_ascii_digit())
                }))
            || !crate::inventory::valid_timestamp(&date.replace('-', "/"), clock)
        {
            return None;
        }
        Some(Submission {
            document: document_uri,
            event: event["resource_uri"].as_str(),
            time,
            stream: document["stream"].as_str(),
        })
    }

    pub(super) fn metadata(&self, id: &DraftRevisionId, txt: &str, xml: &str) -> Option<Value> {
        let submitted = self.submission(id)?;
        let doc = self
            .facts_for("document")
            .iter()
            .find(|doc| doc["resource_uri"] == submitted.document)?;
        let current = doc["rev"].as_str().and_then(DraftRevision::new);
        let current_revision = current == Some(id.revision());
        let state = doc["states"]
            .as_array()
            .and_then(|states| {
                self.facts_for("state")
                    .iter()
                    .find(|candidate| states.contains(&candidate["resource_uri"]))
            })
            .and_then(|state| state["slug"].as_str());
        let mut links = Vec::new();
        for (facet, owner, target, direction) in [
            ("outgoing", "source", "target", "outgoing"),
            ("incoming", "target", "source", "incoming"),
        ] {
            for row in self
                .facts_for(facet)
                .iter()
                .filter(|row| row[owner] == submitted.document)
            {
                let Some(name) = row[target]
                    .as_str()
                    .and_then(|uri| uri.strip_prefix("/api/v1/doc/document/"))
                    .and_then(|uri| uri.strip_suffix('/'))
                else {
                    continue;
                };
                let Some(evidence) = row["id"].as_i64() else {
                    continue;
                };
                let evidence_url =
                    format!("https://{TRACKER}/api/v1/doc/relateddocument/{evidence}/");
                let relation = row["relationship"].as_str().and_then(|uri| {
                    uri.strip_prefix("/api/v1/name/docrelationshipname/")?
                        .strip_suffix('/')
                });
                match relation {
                    Some("replaces")
                        if DraftName::new(name).is_some() && name != id.name().as_str() =>
                    {
                        links.push(json!({"kind":"replaces","scope":"series","direction":direction,
                            "target_kind":"series","target_series":name,"evidence_url":evidence_url}));
                    }
                    Some("became_rfc") if direction == "outgoing" => {
                        if let Some(number) = name
                            .strip_prefix("rfc")
                            .and_then(|digits| digits.parse::<i32>().ok())
                            .and_then(RfcNumber::new)
                            .filter(|n| name == format!("rfc{}", n.get()))
                        {
                            links.push(json!({"kind":"published_as","scope":"series","direction":direction,
                                "target_kind":"rfc","target_rfc":number.get(),"evidence_url":evidence_url}));
                        }
                    }
                    _ => {}
                }
            }
        }
        links.sort_by_cached_key(Value::to_string);
        links.dedup();
        links.truncate(32);
        let archive = match (txt, xml) {
            ("verified", _) | (_, "verified") => "available",
            ("absent", "absent") => "absent",
            _ => "unknown",
        };
        Some(json!({
            "title":doc["title"], "tracker_revision":current.map(|rev| rev.to_string()),
            "submitted_at":submitted.time,
            "submission_evidence_url":submitted.event.filter(|uri| uri.starts_with("/api/v1/doc/docevent/"))
                .map(|uri| format!("https://{TRACKER}{uri}")),
            "archive_state":archive,"txt_coverage":txt,"xml_coverage":xml,
            "active":if current_revision { state.map(|state| state == "active") } else { None },
            "expired":if current_revision { state.map(|state| state == "expired") } else { None },
            "withdrawn":if current_revision { state.map(|state| matches!(state, "auth-rm" | "ietf-rm")) } else { None },
            "superseded":current.and_then(|rev| (rev >= id.revision()).then_some(rev > id.revision())),
            "replaced":if current_revision && state == Some("repl") { Some(true) } else { None },
            "published_as_rfc":if current_revision && state == Some("rfc") { Some(true) } else { None },
            "relationships":links,
        }))
    }

    fn facts_for(&self, facet: &str) -> &[Value] {
        self.outcomes
            .iter()
            .find(|value| value["facet"] == facet)
            .and_then(|value| value["observation"]["facts"].as_array())
            .map_or(&[], Vec::as_slice)
    }
}

fn valid_next(current: &Url, next: &str, offset: usize) -> Result<bool> {
    if next.len() > 2048 {
        return Ok(false);
    }
    let next = current.join(next)?;
    let mut expected: Vec<_> = current.query_pairs().into_owned().collect();
    expected.retain(|(key, _)| key != "offset");
    expected.push(("offset".to_owned(), offset.to_string()));
    expected.sort_unstable();
    let mut actual: Vec<_> = next.query_pairs().into_owned().collect();
    actual.sort_unstable();
    Ok(current.origin() == next.origin()
        && current.path() == next.path()
        && next.username().is_empty()
        && next.password().is_none()
        && next.fragment().is_none()
        && expected == actual)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recheck_rejects_changed_rows() {
        let mut tracker = Tracker::default();
        let names = [DraftRevisionId::new("draft-example-00").unwrap()];
        let url = tracker.url(&names).unwrap().unwrap();
        for id in [1, 2] {
            let page = json!({"meta":{"total_count":1,"offset":0,"limit":25,"next":null},
                "objects":[{"id":id,"name":"draft-example"}]});
            tracker.accept(&url, &serde_json::to_vec(&page).unwrap());
        }
        assert!(tracker.incomplete);
        assert_eq!(tracker.facet, 1);
    }

    #[test]
    fn refuses_page_links_outside_the_query() {
        let url = Url::parse("https://datatracker.ietf.org/api/v1/doc/document/?offset=0&limit=25")
            .unwrap();
        assert!(valid_next(&url, "?limit=25&offset=25", 25).unwrap());
        assert!(
            !valid_next(
                &url,
                "//example.org/api/v1/doc/document/?limit=25&offset=25",
                25
            )
            .unwrap()
        );
        assert!(!valid_next(&url, "?limit=25&offset=25&offset=0", 25).unwrap());
    }
}
