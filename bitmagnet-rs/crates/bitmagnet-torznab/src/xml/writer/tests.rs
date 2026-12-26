use super::{AttributeValue, XmlWriter};

/// What a client must read where `text` was written. The ranges are those of `Char` in XML 1.0.
pub(in crate::xml) fn held(text: &str) -> String {
    text.chars()
        .map(|character| match character {
            '\t' | '\n' | '\r' | ' '..='\u{d7ff}' => character,
            '\u{e000}'..='\u{fffd}' | '\u{10000}'.. => character,
            _ => '\u{fffd}',
        })
        .collect()
}

/// Every character that Rust has, between others, in an element and in an attribute.
#[test]
fn a_parser_reads_back_every_character() {
    for first in (0..=u32::from(char::MAX)).step_by(0x1000) {
        let text: String = (first..first + 0x1000).filter_map(char::from_u32).collect();
        let held = held(&text);
        let mut writer = XmlWriter::new();
        let attribute = ("attribute", AttributeValue::Text(&text));
        writer.root_start("root", &[attribute]).expect("a start");
        writer.text("element", &text).expect("a text");
        writer.end("root").expect("an end");

        let xml = String::from_utf8(writer.finish()).expect("UTF-8");
        let document = roxmltree::Document::parse(&xml).expect("a document");
        let root = document.root_element();
        assert_eq!(
            root.attribute("attribute").unwrap_or_default(),
            held,
            "{first:#x}"
        );
        let element = root.first_element_child().expect("an element");
        assert_eq!(element.text().unwrap_or_default(), held, "{first:#x}");
    }
}

#[test]
fn text_is_escaped_as_go_escapes_it() {
    let mut writer = XmlWriter::new();
    writer.write_text("&<>\"'\t\n\r\u{1}\u{7f}");
    let xml = String::from_utf8(writer.finish()).expect("UTF-8");
    assert!(
        xml.ends_with("?>\n&amp;&lt;&gt;&#34;&#39;&#x9;&#xA;&#xD;\u{fffd}\u{7f}"),
        "{xml}"
    );
}
