//! Structural XML validation for archived bytes. Entity references stay lexical.

use quick_xml::{
    Reader,
    events::{BytesStart, Event},
};

const MAX_EVENTS: usize = 250_000;
const MAX_DEPTH: usize = 128;
const MAX_ATTRIBUTES: usize = 128;

pub(super) fn valid(bytes: &[u8], id: &str) -> bool {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return false;
    };
    let mut reader = Reader::from_str(text);
    reader.config_mut().check_comments = true;
    let mut depth = 0usize;
    let mut root = false;
    let mut doctype = false;
    for index in 0..MAX_EVENTS {
        match reader.read_event() {
            Ok(event @ (Event::Start(_) | Event::Empty(_))) => {
                let (start, open) = match event {
                    Event::Start(start) => (start, true),
                    Event::Empty(start) => (start, false),
                    _ => unreachable!(),
                };
                if depth == 0 {
                    if root || start.name().as_ref() != "rfc" || !attributes(&start, Some(id)) {
                        return false;
                    }
                    root = true;
                } else if !attributes(&start, None) {
                    return false;
                }
                depth += usize::from(open);
                if depth > MAX_DEPTH {
                    return false;
                }
            }
            Ok(Event::End(_)) if depth != 0 => depth -= 1,
            Ok(Event::DocType(text))
                if !root
                    && !doctype
                    && text.as_ref().split_ascii_whitespace().next() == Some("rfc") =>
            {
                doctype = true
            }
            Ok(Event::Decl(_)) if index == 0 => (),
            Ok(Event::Comment(_) | Event::PI(_)) => (),
            Ok(Event::GeneralRef(_) | Event::CData(_)) if depth != 0 => (),
            Ok(Event::Text(text))
                if depth != 0 || text.as_ref().bytes().all(|byte| byte.is_ascii_whitespace()) => {}
            Ok(Event::Eof) => return root && depth == 0,
            _ => return false,
        }
    }
    false
}

fn attributes(start: &BytesStart<'_>, expected: Option<&str>) -> bool {
    let mut matches = expected.is_none();
    for (index, attribute) in start.attributes().enumerate() {
        let Ok(attribute) = attribute else {
            return false;
        };
        if index >= MAX_ATTRIBUTES {
            return false;
        }
        if let Some(id) = expected
            && attribute.key.as_ref() == "docName"
        {
            matches = attribute.value.as_ref() == id;
        }
    }
    matches
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_legacy_dtds_and_entities_inert() {
        const ID: &str = "draft-example-00";
        assert!(valid(
            br#"<?xml version="1.0"?>
<!DOCTYPE rfc SYSTEM "external.dtd" [<!ENTITY external SYSTEM "about:blank">]>
<rfc docName="draft-example-00"><front>&external; &nbsp;</front></rfc>"#,
            ID
        ));
        assert!(!valid(
            br#"<rfc docName="draft-example-00"><front></rfc>"#,
            ID
        ));
        assert!(!valid(
            br#"<rfc docName="draft-example-00" docName="draft-other-00"/>"#,
            ID
        ));
        assert!(!valid(br#"<rfc docName="draft-other-00"/>"#, ID));
        assert!(!valid(
            br#"<rfc docName="draft-example-00"/><rfc docName="draft-example-00"/>"#,
            ID
        ));
    }
}
