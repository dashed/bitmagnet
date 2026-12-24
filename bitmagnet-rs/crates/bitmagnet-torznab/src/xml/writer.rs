//! Writes XML as Go's `encoding/xml` does.
//!
//! No other module can reach the output, and the name of an element or an attribute is a constant. So
//! whatever text comes from the database, it is escaped.

use std::fmt::{self, Write as _};

const XML_HEADER: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

#[derive(Clone, Copy)]
pub(super) enum AttributeValue<'a> {
    Text(&'a str),
    I32(i32),
    U32(u32),
    U64(u64),
}

type Attribute<'a> = (&'static str, AttributeValue<'a>);

/// A whole document. Only the writer makes one, so all of its texts are escaped.
#[derive(Debug)]
pub(crate) struct Document(String);

impl Document {
    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.0.into_bytes()
    }
}

pub(super) struct XmlWriter {
    output: String,
    depth: usize,
}

impl XmlWriter {
    pub(super) fn new() -> Self {
        Self {
            output: XML_HEADER.to_owned(),
            depth: 0,
        }
    }

    pub(super) fn root_start(
        &mut self,
        name: &'static str,
        attributes: &[Attribute<'_>],
    ) -> fmt::Result {
        self.write_start_tag(name, attributes)?;
        self.depth += 1;
        Ok(())
    }

    pub(super) fn root_expanded(
        &mut self,
        name: &'static str,
        attributes: &[Attribute<'_>],
    ) -> fmt::Result {
        self.write_start_tag(name, attributes)?;
        self.write_end_tag(name);
        Ok(())
    }

    pub(super) fn start(
        &mut self,
        name: &'static str,
        attributes: &[Attribute<'_>],
    ) -> fmt::Result {
        self.start_line();
        self.write_start_tag(name, attributes)?;
        self.depth += 1;
        Ok(())
    }

    pub(super) fn expanded(
        &mut self,
        name: &'static str,
        attributes: &[Attribute<'_>],
    ) -> fmt::Result {
        self.start_line();
        self.write_start_tag(name, attributes)?;
        self.write_end_tag(name);
        Ok(())
    }

    pub(super) fn text(&mut self, name: &'static str, value: &str) -> fmt::Result {
        self.start_line();
        self.write_start_tag(name, &[])?;
        self.write_text(value);
        self.write_end_tag(name);
        Ok(())
    }

    pub(super) fn number(&mut self, name: &'static str, value: u64) -> fmt::Result {
        self.start_line();
        self.write_start_tag(name, &[])?;
        write!(self.output, "{value}")?;
        self.write_end_tag(name);
        Ok(())
    }

    pub(super) fn end(&mut self, name: &'static str) -> fmt::Result {
        self.depth = self.depth.checked_sub(1).ok_or(fmt::Error)?;
        self.start_line();
        self.write_end_tag(name);
        Ok(())
    }

    pub(super) fn finish(self) -> Document {
        Document(self.output)
    }

    fn start_line(&mut self) {
        self.output.push('\n');
        for _ in 0..self.depth {
            self.output.push_str("  ");
        }
    }

    fn write_start_tag(&mut self, name: &'static str, attributes: &[Attribute<'_>]) -> fmt::Result {
        self.output.push('<');
        self.output.push_str(name);

        for (attribute_name, attribute_value) in attributes {
            self.output.push(' ');
            self.output.push_str(attribute_name);
            self.output.push_str("=\"");
            match attribute_value {
                AttributeValue::Text(value) => self.write_text(value),
                AttributeValue::I32(value) => write!(self.output, "{value}")?,
                AttributeValue::U32(value) => write!(self.output, "{value}")?,
                AttributeValue::U64(value) => write!(self.output, "{value}")?,
            }
            self.output.push('"');
        }

        self.output.push('>');
        Ok(())
    }

    fn write_end_tag(&mut self, name: &'static str) {
        self.output.push_str("</");
        self.output.push_str(name);
        self.output.push('>');
    }

    /// The only way for a text into the document.
    fn write_text(&mut self, text: &str) {
        for character in text.chars() {
            match escape(character) {
                Some(written) => self.output.push_str(written),
                None => self.output.push(character),
            }
        }
    }
}

/// How a character is written, or `None` if it is written as it is.
///
/// XML 1.0 can't hold some characters, and a client can't read a document with one. As in Go, each
/// becomes U+FFFD.
const fn escape(character: char) -> Option<&'static str> {
    Some(match character {
        '&' => "&amp;",
        '<' => "&lt;",
        '>' => "&gt;",
        '"' => "&#34;",
        '\'' => "&#39;",
        '\t' => "&#x9;",
        '\n' => "&#xA;",
        '\r' => "&#xD;",
        '\0'..='\x1f' | '\u{fffe}' | '\u{ffff}' => "\u{fffd}",
        _ => return None,
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::{AttributeValue, Document, XmlWriter};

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

            let Document(xml) = writer.finish();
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
        let Document(xml) = writer.finish();
        assert!(
            xml.ends_with("?>\n&amp;&lt;&gt;&#34;&#39;&#x9;&#xA;&#xD;\u{fffd}\u{7f}"),
            "{xml}"
        );
    }
}
