use std::{fmt::Write, ops::Range};

use rfc_core::BlobDigest;
use tokio_postgres::{Transaction, types::ToSql};

use crate::{
    SearchError,
    query::{Direction, Expr, Family, Field, Match, Predicate, QueryError},
};

mod native;
pub(crate) use native::{HYDRATE, configure_native};

const MAX_TERMS: usize = 64;
const TOKENIZE: &str = "SELECT literal, ARRAY(
    SELECT DISTINCT term.lexeme COLLATE pg_catalog.\"C\" AS lexeme
    FROM pg_catalog.ts_debug('pg_catalog.simple'::regconfig, literal) AS token
    CROSS JOIN LATERAL pg_catalog.unnest(token.lexemes) AS term(lexeme)
    WHERE octet_length(token.token) < 2048 AND octet_length(term.lexeme) BETWEEN 1 AND 2047
    ORDER BY lexeme LIMIT 65)
    FROM pg_catalog.unnest($1::text[]) input(literal)";

// Bound membership before the projection joins. A limited outer query can
// still repeatedly scan the projected relations while finding the batch.
pub(crate) const WINDOW: &str = "WITH members AS MATERIALIZED (
    SELECT rfc_id,document_version FROM generation_documents
    WHERE generation_id=$1 AND rfc_id>$2::integer ORDER BY rfc_id LIMIT $3
    )
    SELECT m.rfc_id::integer AS rfc_id, d.byte_length::bigint,
    coalesce(sr.evidence->>'search'='true',false) AND (coalesce(cap.denied,0) & 8) = 0
        AND coalesce(b.integrity_state='verified',false) AS permitted,
    d.txt_digest::bytea AS digest
    FROM members m
    JOIN LATERAL (SELECT byte_length,txt_digest FROM document_versions
        WHERE identity=m.document_version LIMIT 1) d ON true
    LEFT JOIN blobs b ON b.digest=d.txt_digest AND b.byte_length=d.byte_length
    LEFT JOIN LATERAL (SELECT evidence FROM source_rights
        WHERE generation_id=$1 AND rfc_id=m.rfc_id LIMIT 1) sr ON true
    LEFT JOIN source_restrictions cap ON cap.rfc_id=m.rfc_id
    ORDER BY m.rfc_id";

pub(crate) fn indexed_window() -> String {
    format!("WITH batch AS MATERIALIZED ({WINDOW}),
        grams AS MATERIALIZED (SELECT * FROM unnest($4::integer[], $5::integer[]) AS g(slot, gram)),
        sealed AS (
            SELECT DISTINCT s.posting_id,s.txt_digest,s.byte_length
            FROM batch b JOIN byte_index_state s ON s.txt_digest=b.digest AND s.byte_length=b.byte_length
            WHERE b.permitted AND s.format_version=1 AND s.checksum IS NOT NULL
        ),
        negatives AS MATERIALIZED (
            SELECT s.txt_digest,s.byte_length,ARRAY(
                SELECT DISTINCT g.slot FROM grams g WHERE (
                    SELECT true FROM byte_index_postings p
                    WHERE p.format_version=1 AND p.posting_id=s.posting_id AND p.gram=g.gram
                    LIMIT 1
                ) IS NULL
            ) AS slots FROM sealed s
        )
        SELECT b.*,coalesce(n.slots,'{{}}'::integer[])
        FROM batch b LEFT JOIN negatives n
            ON b.permitted AND n.txt_digest=b.digest AND n.byte_length=b.byte_length
        ORDER BY b.rfc_id")
}

#[derive(Debug)]
pub(crate) enum Logic {
    Leaf(usize),
    Not(Box<Logic>),
    And(Vec<Logic>),
    Or(Vec<Logic>),
}

impl Logic {
    fn from_expr(expr: Expr, leaves: &mut Vec<Leaf>) -> Self {
        match expr {
            Expr::Predicate(predicate, span) => {
                let slot = leaves
                    .iter()
                    .position(|leaf| leaf.predicate == predicate)
                    .unwrap_or_else(|| {
                        leaves.push(Leaf {
                            predicate,
                            span,
                            terms: Vec::new(),
                        });
                        leaves.len() - 1
                    });
                Self::Leaf(slot)
            }
            Expr::Not(child) => Self::Not(Box::new(Self::from_expr(*child, leaves))),
            Expr::And(children) => Self::And(
                children
                    .into_iter()
                    .map(|child| Self::from_expr(child, leaves))
                    .collect(),
            ),
            Expr::Or(children) => Self::Or(
                children
                    .into_iter()
                    .map(|child| Self::from_expr(child, leaves))
                    .collect(),
            ),
        }
    }

    fn write_sql(&self, sql: &mut String) {
        match self {
            Self::Leaf(slot) => write!(sql, "f.predicates[{}]", slot + 1).unwrap(),
            Self::Not(child) => {
                sql.push_str("(NOT ");
                child.write_sql(sql);
                sql.push(')');
            }
            Self::And(children) | Self::Or(children) => {
                let op = if matches!(self, Self::And(_)) {
                    " AND "
                } else {
                    " OR "
                };
                sql.push('(');
                for (i, child) in children.iter().enumerate() {
                    if i != 0 {
                        sql.push_str(op);
                    }
                    child.write_sql(sql);
                }
                sql.push(')');
            }
        }
    }

    fn value(&self, facts: &[Option<bool>]) -> Option<bool> {
        match self {
            Self::Leaf(slot) => facts[*slot],
            Self::Not(child) => child.value(facts).map(|value| !value),
            Self::And(children) | Self::Or(children) => {
                let deciding = matches!(self, Self::Or(_));
                let mut unknown = false;
                for child in children {
                    match child.value(facts) {
                        Some(value) if value == deciding => return Some(deciding),
                        None => unknown = true,
                        _ => {}
                    }
                }
                (!unknown).then_some(!deciding)
            }
        }
    }

    pub fn witnesses(&self, facts: &[Option<bool>], needed: bool, output: &mut Vec<usize>) {
        if self.value(facts) != Some(needed) {
            return;
        }
        match self {
            Self::Leaf(slot) if needed => output.push(*slot),
            Self::Leaf(_) => {}
            Self::Not(child) => child.witnesses(facts, !needed, output),
            Self::And(children) | Self::Or(children) => {
                for child in children {
                    child.witnesses(facts, needed, output);
                }
            }
        }
    }
}

pub(crate) struct Leaf {
    pub predicate: Predicate,
    span: Range<usize>,
    terms: Vec<String>,
}

pub(crate) struct Plan {
    pub logic: Logic,
    pub leaves: Vec<Leaf>,
    pub exact: Vec<usize>,
    expression: String,
}

pub(crate) enum Strategy {
    Native,
    Hybrid,
}

impl Plan {
    pub fn new(expr: Expr) -> Self {
        let mut leaves = Vec::new();
        let logic = Logic::from_expr(expr, &mut leaves);
        let exact = leaves
            .iter()
            .enumerate()
            .filter_map(|(slot, leaf)| {
                matches!(
                    leaf.predicate,
                    Predicate::Text(Field::Fulltext, Match::Exact, _)
                )
                .then_some(slot)
            })
            .collect();
        let mut expression = String::new();
        logic.write_sql(&mut expression);
        Self {
            logic,
            leaves,
            exact,
            expression,
        }
    }

    pub fn fingerprint(&self, limit: u16, include_snippets: bool) -> String {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"rfc-search-arguments-v1\0");
        bytes.extend_from_slice(&limit.to_be_bytes());
        bytes.push(u8::from(include_snippets));
        bytes.extend_from_slice(&(self.expression.len() as u32).to_be_bytes());
        bytes.extend_from_slice(self.expression.as_bytes());
        for leaf in &self.leaves {
            match &leaf.predicate {
                Predicate::Text(field, mode, literal) => {
                    bytes.extend_from_slice(&[0, *field as u8, *mode as u8]);
                    bytes.extend_from_slice(&(literal.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(literal.as_bytes());
                }
                Predicate::Relation(family, direction, target) => {
                    bytes.extend_from_slice(&[1, *family as u8, *direction as u8]);
                    bytes.extend_from_slice(&target.get().to_be_bytes());
                }
                Predicate::Obsoleted(value) => bytes.extend_from_slice(&[2, (*value).into()]),
                Predicate::Status(label) => {
                    bytes.push(3);
                    bytes.extend_from_slice(&(label.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(label.as_bytes());
                }
            }
        }
        BlobDigest::hash(&bytes).to_string()
    }

    pub async fn normalize(&mut self, tx: &Transaction<'_>) -> Result<(), SearchError> {
        let literals: Vec<_> = self
            .leaves
            .iter()
            .filter_map(|leaf| match &leaf.predicate {
                Predicate::Text(_, Match::Token, literal) => Some(literal.as_str()),
                _ => None,
            })
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        if literals.is_empty() {
            return Ok(());
        }
        let normalized: std::collections::BTreeMap<String, Vec<String>> = tx
            .query(TOKENIZE, &[&literals])
            .await?
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let mut total = 0;
        for leaf in &mut self.leaves {
            if let Predicate::Text(_, Match::Token, literal) = &leaf.predicate {
                leaf.terms.clone_from(&normalized[literal]);
                if leaf.terms.is_empty() {
                    return Err(QueryError::new(
                        "invalid_query_syntax",
                        "Token literal has no searchable terms",
                        leaf.span.clone(),
                    )
                    .into());
                }
                total += leaf.terms.len();
                if total > MAX_TERMS {
                    return Err(QueryError::new(
                        "query_too_complex",
                        "Query exceeds 64 normalized token terms",
                        leaf.span.clone(),
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    pub fn has_status(&self) -> bool {
        self.leaves
            .iter()
            .any(|leaf| matches!(leaf.predicate, Predicate::Status(_)))
    }

    pub fn strategy(&self) -> Strategy {
        if self.exact.is_empty() {
            Strategy::Native
        } else {
            Strategy::Hybrid
        }
    }

    pub fn compile(&self) -> Evaluation {
        // These scalar lookups stay tied to each bounded candidate. A broad
        // hash or semi-join could scan historical observations or coverage rows.
        let mut sql = String::from("WITH f AS MATERIALIZED (SELECT m.rfc_id::integer,
            CASE WHEN octet_length(m.title)+coalesce(octet_length(m.stream),0)<=262144 THEN m.title END,
            CASE WHEN octet_length(m.stream)<=262144 THEN m.stream END,
            d.txt_digest::bytea,d.byte_length::bigint,d.encoding,d.notice_policy,d.notice_state::text,
            (SELECT o.source_url FROM source_observations o WHERE o.identity=m.txt_observation LIMIT 1),
            m.document_version::bytea,
            coalesce(p.method, (SELECT o.verification_method FROM source_observations o
                WHERE o.identity=m.txt_observation LIMIT 1)) AS verification_method,
            p.algorithm AS verification_algorithm, sr.identity::bytea AS policy_identity,
    sr.evidence::text AS policy_evidence, m.metadata_identity::bytea AS policy_metadata,
    coalesce(cap.denied, 0) AS policy_denied,ARRAY[");
        let mut params = Vec::new();
        for (slot, leaf) in self.leaves.iter().enumerate() {
            if slot != 0 {
                sql.push(',');
            }
            let parameter = params.len() + 6;
            match &leaf.predicate {
                Predicate::Text(Field::Title, Match::Exact, literal) => {
                    params.push(Parameter::Literal(literal.clone()));
                    write!(
                        sql,
                        "strpos(m.title COLLATE pg_catalog.\"C\",${parameter}::text)>0"
                    )
                    .unwrap();
                }
                Predicate::Text(Field::Fulltext, Match::Exact, _) => {
                    let exact = self.exact.iter().position(|&index| index == slot).unwrap();
                    write!(
                        sql,
                        "(CASE WHEN (coalesce(cap.denied,0) & 8) = 0 AND sr.evidence->>'search'='true' THEN CASE get_byte(x.facts,{exact}) WHEN 1 THEN true WHEN 0 THEN false END END)"
                    )
                    .unwrap();
                }
                Predicate::Text(Field::Title, Match::Token, _) => {
                    params.push(Parameter::Terms(leaf.terms.clone()));
                    write!(sql, "ARRAY(SELECT term.lexeme
                        FROM pg_catalog.ts_debug('pg_catalog.simple'::regconfig,m.title) token
                        CROSS JOIN LATERAL pg_catalog.unnest(token.lexemes) term(lexeme)
                        WHERE octet_length(token.token)<2048 AND octet_length(term.lexeme) BETWEEN 1 AND 2047)
                        COLLATE pg_catalog.\"C\" @> ${parameter}::text[]").unwrap();
                }
                Predicate::Text(Field::Fulltext, Match::Token, _) => {
                    params.push(Parameter::Terms(leaf.terms.clone()));
                    write!(sql, "(CASE WHEN (coalesce(cap.denied,0) & 8) = 0 AND sr.evidence->>'search'='true' AND d.index_version='rfc-original-bytes-pg19-1'
                        AND d.line_starts IS NOT NULL AND d.encoding='utf8' THEN
                        CASE WHEN NOT EXISTS (SELECT FROM pg_catalog.unnest(${parameter}::text[]) term(lexeme)
                            WHERE NOT EXISTS (SELECT FROM document_lexemes lexeme
                                WHERE lexeme.document_version=m.document_version
                                AND lexeme.lexeme=term.lexeme COLLATE pg_catalog.\"C\"))
                        THEN true WHEN d.indexing_state='complete' THEN false END END)").unwrap();
                }
                Predicate::Status(label) => {
                    params.push(Parameter::Literal(label.clone()));
                    write_status(&mut sql, parameter);
                }
                Predicate::Relation(family, direction, target) => {
                    params.push(Parameter::Rfc(i32::try_from(target.get()).unwrap()));
                    write_relation(&mut sql, *family, *direction, parameter);
                }
                Predicate::Obsoleted(value) => {
                    if !value {
                        sql.push_str("NOT ");
                    }
                    sql.push_str("(CASE WHEN (SELECT true FROM rfc_relations e
                        WHERE e.generation_id=m.generation_id AND e.target_rfc=m.rfc_id AND e.kind='obsoletes'
                        LIMIT 1) THEN true WHEN (SELECT c.state='complete' FROM relation_coverage c
                        WHERE c.generation_id=m.generation_id AND c.scope='catalog' AND c.rfc_id IS NULL
                        AND c.family='obsoletes' LIMIT 1) THEN false END)");
                }
            }
        }
        sql.push_str(
            "] AS predicates FROM generation_documents m
            JOIN document_versions d ON d.identity=m.document_version
            LEFT JOIN source_rights sr ON (sr.generation_id,sr.rfc_id) = (m.generation_id,m.rfc_id)
    LEFT JOIN source_restrictions cap ON cap.rfc_id=m.rfc_id
            LEFT JOIN LATERAL (
                SELECT method, algorithm FROM generation_source_evidence p
                WHERE (p.generation_id,p.rfc_id) = (m.generation_id,m.rfc_id) LIMIT 1
            ) p ON true
            LEFT JOIN ROWS FROM (pg_catalog.unnest($4::integer[]), pg_catalog.unnest($5::bytea[]))
                AS x(rfc_id,facts) ON x.rfc_id=m.rfc_id
            WHERE m.generation_id=$1 AND m.rfc_id>$2::integer AND m.rfc_id<=$3::integer)
            SELECT f.*,",
        );
        sql.push_str(&self.expression);
        sql.push_str(" AS matches FROM f ORDER BY f.rfc_id");
        Evaluation { sql, params }
    }
}

// Both executors use the same nullable, ASCII-only categorical comparison.
fn write_status(sql: &mut String, parameter: usize) {
    write!(sql, "(NULLIF(pg_catalog.upper(pg_catalog.btrim(m.current_status,' ') COLLATE pg_catalog.\"C\"),'') = ${parameter}::text COLLATE pg_catalog.\"C\")").unwrap();
}

fn write_relation(sql: &mut String, family: Family, direction: Direction, parameter: usize) {
    let (kinds, coverage) = match family {
        Family::References => (
            "'normative_reference','informative_reference','unclassified_reference'",
            "all_references",
        ),
        Family::Normative => ("'normative_reference'", "classified_references"),
        Family::Informative => ("'informative_reference'", "classified_references"),
        Family::Updates => ("'updates'", "updates"),
        Family::Obsoletes => ("'obsoletes'", "obsoletes"),
    };
    let supplied = format!("${parameter}::integer");
    let (source, target) = match direction {
        Direction::Outgoing => ("m.rfc_id", supplied.as_str()),
        Direction::Incoming => (supplied.as_str(), "m.rfc_id"),
    };
    write!(
        sql,
        "(CASE WHEN (SELECT true FROM rfc_relations e
        WHERE e.generation_id=m.generation_id AND e.source_rfc={source} AND e.target_rfc={target}
        AND e.kind IN ({kinds}) LIMIT 1) THEN true
        WHEN (SELECT c.state='complete' FROM relation_coverage c
        WHERE c.generation_id=m.generation_id AND c.scope='document' AND c.rfc_id={source}
        AND c.family='{coverage}' LIMIT 1)"
    )
    .unwrap();
    if matches!(family, Family::Normative | Family::Informative) {
        write!(sql, " AND (SELECT true FROM rfc_relations e
            WHERE e.generation_id=m.generation_id AND e.source_rfc={source} AND e.target_rfc={target}
            AND e.kind='unclassified_reference' LIMIT 1) IS NULL").unwrap();
    }
    sql.push_str(" THEN false END)");
}

enum Parameter {
    Literal(String),
    Terms(Vec<String>),
    Rfc(i32),
    Numbers(Vec<i32>),
}

pub(crate) struct Evaluation {
    pub sql: String,
    params: Vec<Parameter>,
}

impl Evaluation {
    pub fn bind<'a, const N: usize>(
        &'a self,
        scope: [&'a (dyn ToSql + Sync); N],
    ) -> Vec<&'a (dyn ToSql + Sync)> {
        scope
            .into_iter()
            .chain(self.params.iter().map(|parameter| match parameter {
                Parameter::Literal(value) => value as &(dyn ToSql + Sync),
                Parameter::Terms(value) => value,
                Parameter::Rfc(value) => value,
                Parameter::Numbers(value) => value,
            }))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::parse;

    #[test]
    fn compiler_never_interpolates_user_values() {
        let hostile = "in::title:\"%_'; -- (SELECT) É\" AND relation::references:12345";
        let plan = Plan::new(parse(hostile).unwrap());
        let evaluation = plan.compile();
        assert!(!evaluation.sql.contains("12345"));
        assert!(!evaluation.sql.contains("(SELECT)"));
        assert!(
            matches!(&evaluation.params[0], Parameter::Literal(value) if value == "%_'; -- (SELECT) É")
        );
        assert!(matches!(&evaluation.params[1], Parameter::Rfc(12345)));
        let native = plan.compile_native();
        assert!(!native.sql.contains("12345"));
        assert!(!native.sql.contains("%_'; -- (SELECT) É"));
        assert!(
            native
                .params
                .iter()
                .any(|param| matches!(param, Parameter::Numbers(ids) if ids == &[12345]))
        );
    }

    #[test]
    fn seeded_queries_keep_values_in_bound_parameters() {
        let mut seed = 20260728_u32;
        for index in 0..512 {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            let id = (seed % 2_000_000_000 + 1) as i32;
            let literal = format!("fixture-{seed:x} É %_ '");
            let field = ["title", "fulltext"][index % 2];
            let operator = ["AND", "OR"][(index / 2) % 2];
            let negation = ["", "!"][(index / 4) % 2];
            let query = format!(
                "{negation}(in::{field}:\"{literal}\" {operator} relation::references:{id})"
            );
            let plan = Plan::new(parse(&query).unwrap());
            let evaluation = plan.compile();
            assert!(!evaluation.sql.contains(&literal));
            match evaluation.params.as_slice() {
                [Parameter::Literal(value), Parameter::Rfc(number)] if field == "title" => {
                    assert_eq!((value, *number), (&literal, id));
                }
                [Parameter::Rfc(number)] if field == "fulltext" => {
                    assert_eq!(*number, id);
                    assert_eq!(plan.exact, [0]);
                }
                _ => panic!("unexpected parameter layout for {query}"),
            }
        }
    }

    #[test]
    fn fingerprint_normalizes_syntax_but_binds_arguments() {
        let plan = |query| Plan::new(parse(query).unwrap());
        let first = plan("depend::id:01");
        let second = plan("(relation :: references : 1)");
        let hash = first.fingerprint(20, false);
        assert_eq!(hash, second.fingerprint(20, false));
        assert_ne!(hash, second.fingerprint(21, false));
        assert_ne!(hash, second.fingerprint(20, true));
    }

    #[test]
    fn status_fingerprint_encoding_and_bound_parameters() {
        let plan = |query| Plan::new(parse(query).unwrap());
        let first = plan(r#"status::" Proposed Standard ""#);
        let label = b"PROPOSED STANDARD";
        let expression = b"f.predicates[1]";
        let mut bytes = b"rfc-search-arguments-v1\0".to_vec();
        bytes.extend_from_slice(&20_u16.to_be_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&(expression.len() as u32).to_be_bytes());
        bytes.extend_from_slice(expression);
        bytes.push(3);
        bytes.extend_from_slice(&(label.len() as u32).to_be_bytes());
        bytes.extend_from_slice(label);
        let hash = first.fingerprint(20, false);
        assert_eq!(hash, BlobDigest::hash(&bytes).to_string());
        assert_eq!(
            hash,
            plan(r#"(status::"proposed standard")"#).fingerprint(20, false)
        );
        assert_ne!(
            hash,
            plan(r#"status::"PROPOSED  STANDARD""#).fingerprint(20, false)
        );
        assert_ne!(
            hash,
            plan(r#"in::title:"PROPOSED STANDARD""#).fingerprint(20, false)
        );
        assert_ne!(hash, first.fingerprint(21, false));
        assert_ne!(hash, first.fingerprint(20, true));
        let duplicate = plan(r#"status::"a" OR status::" A ""#);
        assert_eq!(duplicate.leaves.len(), 1);
        assert!(duplicate.exact.is_empty());

        let categorical = plan(r#"status::"X %_ ' LABEL" AND in::title:"TLS""#);
        for evaluation in [categorical.compile(), categorical.compile_native()] {
            assert!(!evaluation.sql.contains("X %_ ' LABEL"));
            assert!(evaluation.sql.contains("m.current_status"));
            assert!(
                matches!(&evaluation.params[0], Parameter::Literal(value) if value == "X %_ ' LABEL")
            );
        }
    }

    #[test]
    fn legacy_search_fingerprint_vectors() {
        // Captured from the pre-feature revision and checked against independently assembled argument bytes.
        let cases: &[(&str, u16, bool, &str)] = &[
            (
                r#"in::fulltext:"TLS""#,
                20,
                false,
                "b2b83b67d2372f3a88d82a8b0307b08e563513b035c5865b6288114eed384ef3",
            ),
            (
                r#"in::fulltext:'TLS'"#,
                20,
                false,
                "d43ab28a40dc85d949713e61eaad080eea79fef2d3031d42ff9f8d0ce73683f7",
            ),
            (
                r#"in::title:"TLS""#,
                20,
                false,
                "fb7ecc07a80d5e5b75b229a24efca0158bf899b183a33bd930893d3746b96dd3",
            ),
            (
                r#"in::title:'TLS'"#,
                20,
                false,
                "521aee7ba6712f223727110cc9b9d2f4685cc5fe3937cd2974e87ebfb1a44941",
            ),
            (
                r#"relation::references:2119"#,
                20,
                false,
                "13bdc9cda941ec8075172b1848ba800cda8ec6cc15fb0e8bc2b122591974ec8d",
            ),
            (
                r#"relation::referenced_by:2119"#,
                20,
                false,
                "85c1d12d2c91cd3c4aa94774ad4ff243155306d960e042047510279a237f94fc",
            ),
            (
                r#"relation::normative_reference:2119"#,
                20,
                false,
                "8cb812e924eb98662e8b0fd6e3dce14e871644aa5114284d9af1b5e30f0ac7f6",
            ),
            (
                r#"relation::normative_referenced_by:2119"#,
                20,
                false,
                "be96aff0cef6c2899589e2b61cf25a352d52226937c27b3e57a648c3ed8649b6",
            ),
            (
                r#"relation::informative_reference:2119"#,
                20,
                false,
                "43368bc41f92213e3e640aaefdc59ad236d727858aa90fb3a8b29eb75463d4e6",
            ),
            (
                r#"relation::informative_referenced_by:2119"#,
                20,
                false,
                "d7ac189067b366206f8c2e2801f1f9971e634dbd20c7d09160f74b66b44c195a",
            ),
            (
                r#"relation::updates:2119"#,
                20,
                false,
                "1dbad592ae8c0a4affb71c6043c9f41adf90dc12c3b58fe9bd17f57aedf7f49e",
            ),
            (
                r#"relation::updated_by:2119"#,
                20,
                false,
                "59e83030fcd6adf93effdca64cb08a5be901689973ec38dfe227b9c57dd87edb",
            ),
            (
                r#"relation::obsoletes:2119"#,
                20,
                false,
                "0e164a94443c3cc5d68aad7fddf6969c059af48eb50a515f6afe0ab304f17a57",
            ),
            (
                r#"relation::obsoleted_by:2119"#,
                20,
                false,
                "7b04fad4850d5e210f2d8215f17e46ae2e57c8328730a53ce71dff0a06aa5fe4",
            ),
            (
                r#"depend::id:02119"#,
                20,
                false,
                "13bdc9cda941ec8075172b1848ba800cda8ec6cc15fb0e8bc2b122591974ec8d",
            ),
            (
                r#"is::obsoleted:false"#,
                20,
                false,
                "5a81222d1ab62d3734283e10fb9afe754afbd21213f1e18e665c4d9b300c7760",
            ),
            (
                r#"is::obsoleted:true"#,
                20,
                false,
                "d1a6aacd3dadfe3cb99731c87118835bafe3fedd781a92a777cddcfc98167a87",
            ),
            (
                r#"NOT(in::title:"TLS" OR relation::updates:2119) AND is::obsoleted:false AND in::title:"TLS""#,
                20,
                false,
                "0b88f754d6baa0095998e620879a170d75d3b98db041c786578b5e1d978bf0f0",
            ),
            (
                r#"(relation :: references : 2119)"#,
                20,
                false,
                "13bdc9cda941ec8075172b1848ba800cda8ec6cc15fb0e8bc2b122591974ec8d",
            ),
            (
                r#"relation::references:2119"#,
                21,
                false,
                "f762d94ad47f77be2103c8eb645e8f097b47ff2e1ff74746bcbe480517c79977",
            ),
            (
                r#"relation::references:2119"#,
                20,
                true,
                "8c7efed9e89ac97ef872f21fea2c155516552de95711f1615b1c8ef8a8581633",
            ),
        ];
        for &(query, limit, snippets, expected) in cases {
            assert_eq!(
                Plan::new(parse(query).unwrap()).fingerprint(limit, snippets),
                expected,
                "{query}"
            );
        }
    }

    #[test]
    fn witnesses_follow_true_branches_and_negation() {
        let plan = Plan::new(
            parse("in::fulltext:'a' AND !in::fulltext:'b' OR !!in::fulltext:'c'").unwrap(),
        );
        let mut output = Vec::new();
        plan.logic
            .witnesses(&[Some(true), None, Some(true)], true, &mut output);
        assert_eq!(output, [2]);
        output.clear();
        plan.logic
            .witnesses(&[Some(true), Some(false), Some(false)], true, &mut output);
        assert_eq!(output, [0]);
    }
}
