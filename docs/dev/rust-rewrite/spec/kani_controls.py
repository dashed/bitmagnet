#!/usr/bin/env python3
"""Plants bugs in the Rust code that Kani proves something about, one at a time, and runs the proofs that
have to refuse it.

    kani_controls.py                     all of them
    kani_controls.py [CRATE...] [K/N]    those of these crates, every Nth from the Kth on
    kani_controls.py list                what there is, if each still fits the code

Each control names the harness and the check in it that fails, from before it ran. Another check that
fails, a proof that runs out of time and code that does not compile are not good enough. That the same
harness holds without the bug is what `campaigns.py harnesses` says.

It works on copies of the workspace, as many at a time as KANI_JOBS says.
"""

import json
import os
import sys

import campaigns
from controls import copies, each, part_of, planted, verdict, with_bug

BLOOM = "bitmagnet-bloom", "src/lib.rs", "proofs"
ADDRESS = "bitmagnet-dht", "src/compact.rs", "compact::proofs"
SCRAPE = "bitmagnet-dht", "src/scrape.rs", "scrape::proofs"
INBOUND = "bitmagnet-dht", "src/inbound.rs", "inbound::proofs"
MESSAGE = "bitmagnet-dht", "src/inbound.rs", "inbound::message_proofs"
ANSWER = "bitmagnet-dht", "src/inbound.rs", "inbound::answer_proofs"
SKIP = "bitmagnet-dht", "src/inbound.rs", "inbound::skip_proofs"
LOOP = "bitmagnet-dht", "src/dht_concurrent_supervisor/step.rs", "dht_concurrent_supervisor::step::proofs"
RECEIVE = "bitmagnet-dht", "src/failed_receive.rs", "failed_receive::proofs"
ENDS = "bitmagnet-dht", "src/dht_crawler_maintenance_supervisor/ends.rs", "dht_crawler_maintenance_supervisor::ends::proofs"
WAIT = "bitmagnet-common", "src/backoff.rs", "backoff::proofs"
PARSER = "bitmagnet-metainfo", "src/lib.rs", "proofs"
VERIFIED = "bitmagnet-metainfo", "src/verified.rs", "verified::proofs"
BACKOFF = "bitmagnet-queue", "src/backoff.rs", "backoff::proofs"
TIMES = "bitmagnet-program", "src/stop.rs", "stop::proofs"
REQUESTS = "bitmagnet-program", "src/lib.rs", "stop::proofs"

# The bug, the harness that refuses it, what the failed check says, and the edits that plant it.
CONTROLS = {
    BLOOM: [
        ("a read takes a bit of the next cell", "reading_a_cell_of_2_bits_gives_them",
         "value >> place & 1 == 1",
         ("data.byte(byte_index) >> byte_offset) & mask)",
          "data.byte(byte_index) >> byte_offset) & (mask << 1 | 1))")),
        ("a read puts the bits of the second byte over those of the first",
         "reading_a_cell_of_3_bits_gives_them", "value >> place & 1 == 1",
         ("        output_shift += take;\n", "")),
        ("a write clears a bit of the next cell", "writing_a_cell_changes_its_bits_and_no_others",
         "bit(cells, position) == expected",
         ("(data.byte(byte_index) & !mask)", "(data.byte(byte_index) & !(mask << 1 | mask))")),
        ("a write puts the same bits into both bytes", "writing_a_cell_changes_its_bits_and_no_others",
         "bit(cells, position) == expected",
         ("value = if take == 8 { 0 } else { value >> take };", "value = if take == 8 { 0 } else { value };")),
        ("an index can be the number of cells", "every_index_is_the_index_of_a_cell", "index < cell_count",
         ("% cell_count as u64) as usize", "% (cell_count as u64 + 1)) as usize")),
        ("the bytes of the cells are rounded down",
         "a_geometry_is_accepted_if_and_only_if_it_keeps_the_documented_limits", "geometry == expected",
         (".checked_add(7)", ".checked_add(0)")),
        ("a filter can have one bit more than 2^32",
         "a_geometry_is_accepted_if_and_only_if_it_keeps_the_documented_limits",
         "geometry.is_ok() == within_limits",
         ("packed_bits as u128 > GO_MUTATION_BIT_CAPACITY {", "packed_bits as u128 > GO_MUTATION_BIT_CAPACITY + 1 {")),
        ("the number of bits wraps around",
         "a_geometry_is_accepted_if_and_only_if_it_keeps_the_documented_limits",
         "geometry.is_ok() == within_limits",
         (".checked_mul(usize::from(bits_per_cell))\n            .ok_or(StableBloomGeometryError::PackedLengthOverflow)?",
          ".wrapping_mul(usize::from(bits_per_cell))")),
        ("a decrement goes below zero", "a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero",
         "attempt to subtract with overflow", ("        if value != 0 {\n", "        if value != 0 || offset == 0 {\n")),
        ("a decrement leaves out the last cell of its run",
         "a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero", "first_held() == expected",
         ("for offset in 0..count {", "for offset in 0..count.saturating_sub(1) {")),
        ("a decrement takes one cell too many",
         "a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero", "first_held() == expected",
         ("for offset in 0..count {", "for offset in 0..count + 1 {")),
        ("a decrement stops at the last cell of the filter",
         "a_decrement_takes_one_from_each_cell_of_its_run_down_to_zero", "invariant",
         ("        ahead - cell_count\n", "        cell_count - 1\n")),
        ("`add` leaves out a cell of the entry", "right_after_add_an_entry_is_found", "filter.test(&[0])",
         ("for &index in &addition.set {", "for &index in &addition.set[1..] {")),
        ("`add` decrements after it has filled the cells",
         "add_fills_the_cells_of_the_entry_and_decrements_one_run",
         "after == after_an_add(&filter, &entry, start, index, before)",
         ("    decrement_adjacent(\n        cells,\n        bits_per_cell,\n        addition.decrement_start,\n        geometry.decrement_cells(),\n        geometry.cell_count(),\n    );\n",
          ""),
         ("        set_cell(cells, bits_per_cell, index, geometry.max_cell_value());\n    }\n",
          "        set_cell(cells, bits_per_cell, index, geometry.max_cell_value());\n    }\n    decrement_adjacent(\n        cells,\n        bits_per_cell,\n        addition.decrement_start,\n        geometry.decrement_cells(),\n        geometry.cell_count(),\n    );\n")),
        ("`add` fills a cell with one less", "an_entry_outlives_two_more_but_not_always_three", "filter.test(&[0])",
         ("index, geometry.max_cell_value());", "index, geometry.max_cell_value() - 1);")),
        ("`test` is content with one cell", "test_finds_an_entry_if_and_only_if_none_of_its_cells_is_zero",
         "found == zeros == 0",
         ("indices(data, geometry).all(", "indices(data, geometry).any(")),
        ("`test` finds everything", "a_new_filter_finds_nothing", "new(geometry).test(&[0])",
         ("geometry.bits_per_cell(), index) != 0)\n", "geometry.bits_per_cell(), index) < 255)\n")),
        ("`test_and_add` looks after the decrement", "test_and_add_answers_like_test_and_leaves_what_add_leaves",
         "answer == found",
         ("        let member = self.test(data);\n        apply(&mut *self.cells, self.geometry, &addition);\n",
          "        apply(&mut *self.cells, self.geometry, &addition);\n        let member = self.test(data);\n")),
        ("the numbers have their lowest byte first",
         "a_filter_is_written_as_go_writes_it", "is_header(&written.header, geometry, &indexes)",
         ("writer.write_all(&value.to_be_bytes())", "writer.write_all(&value.to_le_bytes())"),
         ("u64::from_be_bytes(bytes)", "u64::from_le_bytes(bytes)")),
        ("bytes after the end are accepted", "a_stream_of_a_wrong_length_is_an_error", "a stream of a wrong length is read",
         ("            std::cmp::Ordering::Greater => {\n                return Err(StableBloomCodecError::TrailingBytes {\n                    expected: expected.encoded_bytes(),\n                    actual_at_least: bytes.len(),\n                })\n            }",
          "            std::cmp::Ordering::Greater => {}")),
        ("an index can be one too high", "a_stream_is_accepted_if_and_only_if_its_header_is_right",
         "decoded.is_ok() == in_range", ("if index >= expected.cell_count() {", "if index > expected.cell_count() {")),
    ],
    ADDRESS: [
        ("the port has its low byte first", "an_ipv4_address_is_written_as_specified_and_read_back",
         "written[place] == specified(address, place)",
         ("self.port.to_be_bytes()", "self.port.to_le_bytes()"),
         ("let port = u16::from_be_bytes(", "let port = u16::from_le_bytes(")),
        ("the port of IPv6 is read from the address", "an_ipv6_address_is_written_as_specified_and_read_back",
         "CompactAddr::decode(&written) == Ok(address)",
         ("(IpAddr::V6(Ipv6Addr::from(octets)), &value[16..])", "(IpAddr::V6(Ipv6Addr::from(octets)), &value[14..16])")),
        ("7 bytes are an address", "only_strings_of_6_or_18_bytes_are_addresses", "value.len() == length(address)",
         ("            6 => (\n", "            6 | 7 => (\n"), ("                &value[4..],\n", "                &value[4..6],\n")),
        ("what follows an ID is left out", "only_strings_of_20_bytes_are_ids", "read.is_ok() == value.len() == 20",
         ("        let bytes: [u8; 20] = value\n", "        let bytes: [u8; 20] = value[..value.len().min(20)]\n")),
        ("the digits of an ID are capital letters", "an_id_is_40_lowercase_hexadecimal_digits_and_read_back",
         "digits[place] == digit(half)",
         ("        digits\n    }\n", "        digits.make_ascii_uppercase();\n        digits\n    }\n")),
        ("capital letters are digits of an ID", "only_40_lowercase_hexadecimal_digits_are_an_id",
         "text[place] == digit(half)", ("any(u8::is_ascii_uppercase)", "any(u8::is_ascii_control)")),
        ("the ID of a node is read behind its address", "a_node_with_ipv4_is_written_as_specified_and_read_back",
         "CompactNode::decode(&written) == Ok(node)", ("&value[..20]", "&value[value.len() - 20..]")),
        ("a part of an entry at the end is left out", "each_ipv4_node_of_a_list_is_read_from_its_place",
         "entries.is_some() == ", (".is_multiple_of(width)", ".is_multiple_of(2)")),
        ("each family is read with the width of the other", "up_to_8_ipv4_nodes_are_read_as_specified",
         "a list of whole nodes is refused",
         ("if ipv6 { 38 } else { 26 };\n    let entries", "if ipv6 { 26 } else { 38 };\n    let entries")),
        ("the eighth node of a list is left out", "up_to_8_ipv6_nodes_are_read_as_specified",
         "nodes.len() == count",
         ("while read_next(", "while each.len() < 7 && read_next(")),
        ("the last of 40 nodes is left out", "forty_ipv4_nodes_are_read_one_by_one",
         "nodes.len() == 40",
         ("while read_next(", "while each.len() < 39 && read_next(")),
        ("the last of 20 IDs is left out", "twenty_ids_are_read_as_specified",
         "ids.len() == count",
         ("while read_next(", "while each.len() < 19 && read_next(")),
        ("behind the eighth entry of a list one is skipped", "the_next_ipv6_node_is_read_behind_the_others",
         "each[done] == (done * WIDTH) as isize",
         ("    let Some(entry) = entries.next() else {\n",
          "    if each.len() == 8 {\n        entries.next();\n    }\n    let Some(entry) = entries.next() else {\n")),
        ("the last entry of a list is taken for its end", "the_next_ipv4_node_is_read_behind_the_others",
         "found == Ok(done < count)",
         ("    let Some(entry) = entries.next() else {\n",
          "    if entries.len() == 1 {\n        return Ok(false);\n    }\n"
          "    let Some(entry) = entries.next() else {\n")),
        ("an entry changes places with the first", "up_to_8_ids_are_read_as_specified",
         "bytes[number * 20 + place] == ",
         ("    each.push(read(entry)?);\n",
          "    each.push(read(entry)?);\n    let last = each.len() - 1;\n    each.swap(0, last);\n")),
        ("a list of IDs is read from its end", "up_to_8_ids_are_read_as_specified",
         "bytes[number * 20 + place] == ",
         ("entries.next() else", "entries.next_back() else")),
        ("a node of IPv4 is written into a list of IPv6",
         "a_node_of_ipv4_in_a_list_of_ipv6_is_an_error", "a node of the other family is written",
         ("node.addr.ip.is_ipv6() != ipv6", "node.addr.ip.is_ipv6() && !ipv6")),
        ("only the first node of a list has to be of its family",
         "a_node_of_ipv6_in_a_list_of_ipv4_is_an_error", "a node of the other family is written",
         ("node.addr.ip.is_ipv6() != ipv6", "output.is_empty() && node.addr.ip.is_ipv6() != ipv6")),
        ("a list of nodes is written from its end", "up_to_8_ipv4_nodes_are_written_as_specified",
         "written[number * width + place] == ", ("for node in nodes {", "for node in nodes.iter().rev() {")),
        ("each node of a list loses its last byte",
         "up_to_8_ipv6_nodes_are_written_as_specified", "written.len() == nodes.len() * width",
         ("node.write_to(output);", "node.write_to(output);\n    output.pop();")),
        ("each node of a list has a byte too many", "an_ipv4_node_is_written_behind_the_others",
         "output.len() == start + WIDTH",
         ("node.write_to(output);", "node.write_to(output);\n    output.push(0);")),
        ("the last of 8 nodes is not written", "up_to_8_ipv6_nodes_are_written_as_specified",
         "written.len() == nodes.len() * width",
         ("for node in nodes {", "for node in nodes.iter().take(7) {")),
        ("behind the eighth entry a port is left out", "an_ipv6_address_is_written_behind_the_others",
         "output.len() == start + WIDTH",
         ("        output.extend_from_slice(&self.port.to_be_bytes());\n",
          "        if output.len() < 9 * 38 {\n            output.extend_from_slice(&self.port.to_be_bytes());\n        }\n")),
        ("each entry makes more room than it needs", "an_id_is_written_behind_the_others", "output.capacity() == room",
         ("output.extend_from_slice(&self.0);", "output.reserve(21);\n        output.extend_from_slice(&self.0);")),
        ("the first ID of a list is written again at the end", "up_to_8_ids_are_written_as_specified",
         "written.len() == ids.len() * 20",
         ("for sample in samples {", "for sample in samples.iter().chain(samples.first()) {")),
        ("the last of 20 IDs is not written", "twenty_ids_are_written_as_specified",
         "written.len() == ids.len() * 20",
         ("for sample in samples {", "for sample in samples.iter().take(19) {")),
        ("an ID changes the first byte of its list", "an_id_is_written_behind_the_others",
         "output.get(earlier).copied() == before",
         ("output.extend_from_slice(&self.0);",
          "output.extend_from_slice(&self.0);\n        output[0] = 0;")),
    ],
    SCRAPE: [
        ("the bits of a byte are counted from the highest", "an_index_sets_its_own_bit_and_no_other",
         "bit(&filter, position) == ", ("|= 1 << (index % 8)", "|= 128 >> (index % 8)")),
        ("an index clears the other bits of its byte", "an_index_sets_its_own_bit_and_no_other",
         "bit(&filter, position) == ", ("|= 1 << (index % 8)", "= 1 << (index % 8)")),
        ("no index is the last bit", "an_index_sets_its_own_bit_and_no_other",
         "bit(&filter, position) == ", ("index % SCRAPE_BLOOM_BITS;", "index % (SCRAPE_BLOOM_BITS - 1);")),
        ("what follows a scrape filter is left out", "only_strings_of_256_bytes_are_scrape_filters",
         "value.len() == 256",
         ("SCRAPE_BLOOM_BYTES] = value\n", "SCRAPE_BLOOM_BYTES] = value[..value.len().min(SCRAPE_BLOOM_BYTES)]\n")),
        ("the first two bytes of a scrape filter change places",
         "only_strings_of_256_bytes_are_scrape_filters", "filter.as_bytes()[place] == value[place]",
         ("let bytes: [u8; SCRAPE", "let mut bytes: [u8; SCRAPE"),
         ("Ok(Self(bytes))", "bytes.swap(0, 1);\n        Ok(Self(bytes))")),
    ],
    INBOUND: [
        ("a look ahead skips a byte", "a_look_ahead_is_the_next_byte", "seen.ok() == next(&cursor)",
         ("            .get(self.offset)\n            .copied()\n            .ok_or_else",
          "            .get(self.offset + 1)\n            .copied()\n            .ok_or_else")),
        ("a container ends with the input", "a_container_ends_at_its_e_and_nowhere_else", "ended.ok() == ",
         ("Some(_) => Ok(false),\n            None => Err(self.unexpected_end()),",
          "Some(_) => Ok(false),\n            None => Ok(true),")),
        ("the e of a container is read again", "a_container_ends_at_its_e_and_nowhere_else", "cursor.offset == ",
         ("self.offset += 1;\n                Ok(true)", "Ok(true)")),
        ("a key can be the last of its dictionary", "a_key_needs_a_value_before_the_dictionary_ends", "has_value == ",
         ("            Some(_) => Ok(()),\n            None =>", "            Some(_) => Ok(()),\n            None if self.offset > 0 => Ok(()),\n            None =>")),
        ("a container can be one level too deep", "a_container_starts_with_its_letter_down_to_the_deepest_level",
         "started.is_ok() == expected", ("if depth > MAX_INBOUND_NESTING_DEPTH {", "if depth > MAX_INBOUND_NESTING_DEPTH + 1 {")),
        ("a container starts with any letter", "a_container_starts_with_its_letter_down_to_the_deepest_level",
         "started.is_ok() == expected", ("if self.input.get(self.offset) != Some(&token) {", "if self.input.get(self.offset).is_none() {")),
        ("a number can have leading zeros", "only_numbers_as_bep_3_writes_them_are_numbers",
         "valid_generic_integer(text) == is_a_number(text)",
         ("        && (digits.len() == 1 || digits[0] != b'0')\n", "")),
        ("-0 is a number", "only_numbers_as_bep_3_writes_them_are_numbers",
         "valid_generic_integer(text) == is_a_number(text)",
         ("        && !(raw.starts_with(b\"-\") && digits == b\"0\")\n", "")),
        ("a number loses its sign", "a_number_of_up_to_5_digits_comes_out_as_it_is_written", "== expected",
         ("value.parse::<i64>().ok()", "value.parse::<i64>().ok().map(i64::wrapping_abs)")),
        ("a number is read without its first byte", "a_number_is_what_the_standard_library_reads_between_i_and_e",
         "read.ok() == ", ("std::str::from_utf8(raw)", "std::str::from_utf8(&raw[1..])")),
        ("a number can have any bytes in it", "a_number_is_what_the_standard_library_reads_between_i_and_e",
         "read.ok() == ", ("let (offset, raw) = self.parse_integer_raw()?;\n        if !valid_generic_integer(raw) {",
          "let (offset, raw) = self.parse_integer_raw()?;\n        if raw.is_empty() {")),
        ("the e of a number is read again", "the_text_of_a_number_ends_at_the_first_e",
         "cursor.offset == end + 1",
         ("let raw = &self.input[start..self.offset];\n        self.offset += 1;", "let raw = &self.input[start..self.offset];")),
        ("a length that does not fit wraps around", "a_length_is_the_number_that_its_digits_write_or_nothing",
         "read == ", ("            .checked_mul(10)?\n", "            .wrapping_mul(10)\n")),
        ("an 8 is read as a 0", "a_length_is_the_number_that_its_digits_write_or_nothing", "read == ",
         ("usize::from(byte.checked_sub(b'0')?)", "usize::from(byte & 7)")),
        ("the length of a string can have leading zeros", "a_string_is_what_follows_its_length_or_an_error",
         "read.is_some() == expected", ("if length_bytes.len() > 1 && length_bytes[0] == b'0' {", "if length_bytes.is_empty() {")),
        ("the last byte of a string is read again", "a_string_is_what_follows_its_length_or_an_error",
         "cursor.offset == start + length",
         ("self.offset = end;\n        Ok((offset, value))", "self.offset = end - 1;\n        Ok((offset, value))")),
        ("a raw string starts at its colon", "a_raw_string_is_what_follows_its_length_or_an_error",
         "== ", ("                offset,\n            },\n        )?;\n        self.offset += 1;\n", "                offset,\n            },\n        )?;\n")),
        ("a string that is cut off is taken as it is", "a_string_with_a_long_length_is_an_error_unless_it_is_there",
         "read.is_some() == ",
         ("                offset: length_start,\n            })?;\n        let value = self\n            .input\n            .get(self.offset..end)",
          "                offset: length_start,\n            })?;\n        let value = self\n            .input\n            .get(self.offset..end.min(self.input.len()))")),
        ("a raw string is cut out without a look at the rest", "a_raw_string_with_a_long_length_is_an_error_unless_it_is_there",
         "slice_index_fail",
         ("                offset,\n            })?;\n        let value = self\n            .input\n            .get(self.offset..end)",
          "                offset,\n            })?;\n        let value = Some(&self.input[self.offset..end])")),
        ("what follows 20 bytes is left out of an ID", "a_string_of_20_bytes_is_read_as_an_id", "read.is_ok() == ",
         ("Id20::from_slice(value).map_err", "Id20::from_slice(&value[..value.len().min(20)]).map_err")),
        ("every ID is zero", "a_string_of_20_bytes_is_read_as_an_id", "id.as_bytes()[place] == ",
         ("Id20::from_slice(value).map_err", "Id20::from_slice(value).map(|_| Id20::ZERO).map_err")),
    ],
    MESSAGE: [
        ("an odd entry costs the whole list", "an_odd_entry_costs_no_other_address", "a list of strings is refused",
         ("values.extend(CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1));",
          "values.push(CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1)"
          ".map_err(|_| self.unexpected_end())?);")),
        ("an odd entry costs the addresses before it", "an_odd_entry_costs_no_other_address", "next.next() == Some(&address)",
         ("values.extend(CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1));",
          "match CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1) {"
          " Ok(value) => values.push(value), Err(_) => values.clear() }")),
        ("a list of addresses comes out backwards", "three_addresses_of_a_list_come_out_in_order", "next.next() == Some(&address)",
         ("values.extend(CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1));",
          "values.insert(0, CompactAddr::decode(self.parse_bytes(\"r.values entry\")?.1)"
          ".map_err(|_| self.unexpected_end())?);")),
        ("an ip without a port costs the message", "an_ip_without_a_port_costs_nothing", "read == Ok(expected)",
         ("message.observed_addr = CompactAddr::decode(self.parse_bytes(\"ip\")?.1).ok();",
          "message.observed_addr = Some(CompactAddr::decode(self.parse_bytes(\"ip\")?.1)"
          ".map_err(|_| self.unexpected_end())?);")),
        ("an ip is left out", "an_ip_without_a_port_costs_nothing", "read == Ok(expected)",
         ("message.observed_addr = CompactAddr::decode(self.parse_bytes(\"ip\")?.1).ok();",
          "self.parse_bytes(\"ip\")?;")),
        ("who asks is left out", "a_ping_comes_out", "read == Ok(expected)",
         ("b\"id\" => args.id = self.parse_id(\"a.id\", depth + 1)?,",
          "b\"id\" => { self.parse_id(\"a.id\", depth + 1)?; }")),
        ("the target is taken for who asks", "a_find_node_comes_out", "read == Ok(expected)",
         ("args.target = Some(self.parse_id(\"a.target\", depth + 1)?)\n                        .filter(|value| *value != Id20::ZERO);",
          "args.id = self.parse_id(\"a.target\", depth + 1)?;")),
        ("a hash is taken for a target", "a_get_peers_comes_out", "read == Ok(expected)",
         ("args.info_hash = Some(self.parse_id(\"a.info_hash\", depth + 1)?)",
          "args.target = Some(self.parse_id(\"a.info_hash\", depth + 1)?)")),
        ("the number of a query is taken for its name", "a_sample_infohashes_comes_out", "read == Ok(expected)",
         ("b\"t\" => {\n                    message.transaction_id =", "b\"t\" => {\n                    message.query =")),
        ("the port of an announcement is cut to 8 bits", "an_announce_peer_comes_out", "read == Ok(expected)",
         ("b\"port\" => args.port = Some(self.parse_scalar_integer(\"a.port\", depth + 1)?.1),",
          "b\"port\" => args.port = Some(self.parse_scalar_integer(\"a.port\", depth + 1)?.1 & 255),")),
        ("an implied port is overlooked", "an_announce_peer_with_an_implied_port_comes_out", "read == Ok(expected)",
         ("args.implied_port = self.parse_bool(\"a.implied_port\", depth + 1)?", "self.parse_bool(\"a.implied_port\", depth + 1)?;")),
        ("a token is left out", "an_announce_peer_comes_out", "read == Ok(expected)",
         ("args.token = ByteString::new(self.parse_scalar_bytes(\"a.token\", depth + 1)?.1)",
          "self.parse_scalar_bytes(\"a.token\", depth + 1)?;")),
    ],
    ANSWER: [
        ("who answers is left out", "an_answer_with_only_an_id_comes_out", "read == Ok(expected)",
         ("b\"id\" => response.id = self.parse_id(\"r.id\", depth + 1)?,",
          "b\"id\" => { self.parse_id(\"r.id\", depth + 1)?; }")),
        ("more than one node is taken for none", "an_answer_with_nodes_comes_out", "read == Ok(expected)",
         ("response.nodes = if value.is_empty() {", "response.nodes = if value.len() > 26 {")),
        ("nodes with IPv6 are taken for the others", "an_answer_with_ipv6_nodes_comes_out", "read == Ok(expected)",
         ("response.nodes6 = if value.is_empty() {", "response.nodes = if value.is_empty() {")),
        ("the token of an answer is left out", "an_answer_with_peers_comes_out", "read == Ok(expected)",
         ("response.token = Some(ByteString::new(", "response.token = None; drop(ByteString::new(")),
        ("the interval is taken for the number of hashes", "an_answer_with_samples_comes_out", "read == Ok(expected)",
         ("response.interval = Some(", "response.num = Some(")),
        ("the code of an error is left out", "an_error_comes_out", "read == Ok(expected)",
         ("Ok(KrpcError { code, message })", "Ok(KrpcError { code: 0 * code, message })")),
        ("the text of an error is left out", "an_error_comes_out", "read == Ok(expected)",
         ("Ok(KrpcError { code, message })", "drop(message); Ok(KrpcError { code, message: ByteString::default() })")),
        ("the two scrape filters are taken for each other", "an_answer_with_both_scrape_filters_comes_out",
         "byte(response.", ("response.seeders_bloom = Some(", "response.peers_bloom = Some("),
         ("b\"BFpe\" => {\n                    let (offset, value) = self.parse_bytes(\"r.BFpe\")?;\n                    response.peers_bloom",
          "b\"BFpe\" => {\n                    let (offset, value) = self.parse_bytes(\"r.BFpe\")?;\n                    response.seeders_bloom")),
    ],
    SKIP: [
        ("a string takes the byte behind it", "a_string_is_a_part_of_the_input", "end <= cursor.input.len()",
         ("self.offset = end;\n        Ok((offset, value))", "self.offset = end + 1;\n        Ok((offset, value))")),
        ("a raw string takes the byte behind it", "a_raw_string_is_a_part_of_the_input", "end <= cursor.input.len()",
         ("self.offset = end;\n        Ok(value)", "self.offset = end + 1;\n        Ok(value)")),
        ("a number needs no end", "a_number_is_a_part_of_the_input", "end <= cursor.input.len()",
         ("\n        if self.input.get(self.offset) != Some(&b'e') {", "\n        if false {")),
        ("an x is taken for a value", "a_skipped_value_ends_inside_the_input", "start < end",
         ("b'd' => self.skip_generic_dictionary(depth)?,", "b'd' => self.skip_generic_dictionary(depth)?,\n            b'x' => {}")),
        ("a skipped list takes the byte behind it", "a_skipped_list_ends_inside_the_input", "end <= cursor.input.len()",
         ("self.skip_generic(depth + 1)?;\n        }\n        Ok(())\n    }\n\n    fn skip_generic_dictionary",
          "self.skip_generic(depth + 1)?;\n        }\n        self.offset += 1;\n        Ok(())\n    }\n\n"
          "    fn skip_generic_dictionary")),
        ("a skipped dictionary takes the byte behind it", "a_skipped_dictionary_ends_inside_the_input",
         "end <= cursor.input.len()",
         ("self.require_dictionary_value()?;\n            self.skip_generic(depth + 1)?;\n        }\n",
          "self.require_dictionary_value()?;\n            self.skip_generic(depth + 1)?;\n        }\n        self.offset += 1;\n")),
        ("a raw number needs no end", "a_skipped_raw_value_ends_inside_the_input", "end <= cursor.input.len()",
         ("\n                if self.input.get(self.offset) != Some(&b'e') {", "\n                if false {")),
        ("a raw container takes the byte behind it", "a_skipped_raw_container_ends_inside_the_input",
         "end <= cursor.input.len()",
         ("self.skip_raw(depth + 1)?;\n        }\n", "self.skip_raw(depth + 1)?;\n        }\n        self.offset += 1;\n")),
    ],
    LOOP: [
        ("a datagram ends the loop", "neither_a_datagram_nor_a_reply_ends_the_loop", "it was asked to stop",
         ("                self.failed_in_a_row = 0;\n                Next::GoOn\n",
          "                self.failed_in_a_row = 0;\n                Next::End(Ending::Stopped)\n")),
        ("a bug in a task is passed over", "neither_a_datagram_nor_a_reply_ends_the_loop", "it goes on after these",
         ("Event::Fault(fault) => Next::End(Ending::Fault(fault)),", "Event::Fault(_) => Next::GoOn,")),
        ("a socket is gone after some failures in all",
         "only_five_failed_receives_in_a_row_mean_that_the_socket_is_gone", "gone exactly after five in a row",
         ("                self.failed_in_a_row = 0;\n", "")),
        ("each reply makes the loop forget the failures",
         "only_five_failed_receives_in_a_row_mean_that_the_socket_is_gone", "gone exactly after five in a row",
         ("Event::Answered => Next::GoOn,",
          "Event::Answered => {\n                self.failed_in_a_row = 0;\n                Next::GoOn\n            }")),
        ("the loop tries again without a pause", "neither_a_datagram_nor_a_reply_ends_the_loop", "it never spins",
         ("Some(wait) => Next::Pause(wait, error),", "Some(_) => Next::Pause(Duration::ZERO, error),")),
        ("a query that is not admitted keeps its place", "each_place_is_for_one_answer_or_given_back_at_once",
         "given back once",
         ("Err(denial) => Taken::Refuse(Some(denial)),",
          "Err(denial) => {\n            std::mem::forget(place);\n            Taken::Refuse(Some(denial))\n        }")),
        ("a query that is not admitted has its answer", "each_place_is_for_one_answer_or_given_back_at_once",
         "a place, and admitted", ("Err(denial) => Taken::Refuse(Some(denial)),", "Err(_) => Taken::Answer(place),")),
        ("a query without a place uses up what its peer may ask", "each_place_is_for_one_answer_or_given_back_at_once",
         "asked once at most",
         ("        return Taken::Refuse(None);\n", "        return Taken::Refuse(admit().err());\n")),
        ("a query gives its place back before its answer", "each_place_is_for_one_answer_or_given_back_at_once",
         "it has its place already",
         ("pub(super) fn take<P, D>(place: Option<P>, admit: impl FnOnce() -> Result<(), D>) -> Taken<P, D> {\n"
          "    let Some(place) = place else {\n        return Taken::Refuse(None);\n    };\n    match admit() {\n"
          "        Ok(()) => Taken::Answer(place),\n",
          "pub(super) fn take<P, D>(place: Option<P>, admit: impl FnOnce() -> Result<(), D>) -> Taken<(), D> {\n"
          "    let Some(place) = place else {\n        return Taken::Refuse(None);\n    };\n    drop(place);\n"
          "    match admit() {\n        Ok(()) => Taken::Answer(()),\n")),
    ],
    RECEIVE: [
        ("after a failed receive there is no wait", "each_failure_in_a_row_waits_twice_as_long_and_the_fifth_is_the_last",
         "wait == expected", ("FIRST_WAIT_MS: u64 = 100;", "FIRST_WAIT_MS: u64 = 0;")),
        ("a socket that is gone is tried for ever", "each_failure_in_a_row_waits_twice_as_long_and_the_fifth_is_the_last",
         "wait == expected", ("if in_a_row >= GONE_AFTER {", "if in_a_row == GONE_AFTER {")),
        ("the socket gets one more try", "the_socket_is_gone_one_and_a_half_seconds_after_the_first_failure",
         "waited == ", ("GONE_AFTER: u32 = 5;", "GONE_AFTER: u32 = 6;")),
    ],
    PARSER: [
        ("the hash that was asked for is not compared", "metadata_is_parsed_exactly_if_it_has_the_hash_that_was_asked_for",
         "parsed exactly if it has the hash that was asked for",
         ("VerifiedInfo::new(requested, raw_info)", "VerifiedInfo::new([0; 20], raw_info)")),
        ("the metadata says itself which hash was asked for",
         "metadata_is_parsed_exactly_if_it_has_the_hash_that_was_asked_for",
         "parsed exactly if it has the hash that was asked for",
         ("VerifiedInfo::new(requested, raw_info)",
          "VerifiedInfo::new(raw_info.first_chunk().copied().unwrap_or(requested), raw_info)")),
        ("a wrong hash is taken for something else", "metadata_is_parsed_exactly_if_it_has_the_hash_that_was_asked_for",
         "or else the hash is wrong", (".ok_or(ParseInfoError::WrongHash)?", ".ok_or(ParseInfoError::PathsTooLong)?")),
        ("only the start of the metadata is compared", "metadata_is_parsed_exactly_if_it_has_the_hash_that_was_asked_for",
         "a digest of all of it",
         ("VerifiedInfo::new(requested, raw_info)",
          "VerifiedInfo::new(requested, &raw_info[..raw_info.len().min(1 << 20)])")),
    ],
    VERIFIED: [
        ("any metadata is taken", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "taken exactly if it has the hash", ("(requested == v1 || requested == v2[..20])", "(true)")),
        ("no metadata is taken", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "taken exactly if it has the hash", ("(requested == v1 || requested == v2[..20])", "(false)")),
        ("only the first byte of a hash counts", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "taken exactly if it has the hash", ("requested == v1", "requested[0] == v1[0]")),
        ("the last bytes of SHA-256 are the hash", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "taken exactly if it has the hash", ("v2[..20]", "v2[12..]")),
        ("both digests have to be right", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "taken exactly if it has the hash", ("requested == v1 ||", "requested == v1 &&")),
        ("a digest leaves out the last byte", "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for",
         "a digest of all of it", ("let v1 = sha1(raw);", "let v1 = sha1(&raw[..raw.len().saturating_sub(1)]);")),
        ("the hash that was asked for is taken for the SHA-1",
         "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for", "with their own digests",
         ("Self { raw, v1, v2 }", "Self { raw, v1: requested, v2 }")),
        ("the parser gets fewer bytes than were compared",
         "metadata_is_taken_exactly_if_it_has_the_hash_that_was_asked_for", "the same bytes",
         ("        self.raw\n", "        &self.raw[..self.raw.len().min(1 << 20)]\n")),
    ],
    ENDS: [
        ("whoever had ended when the stop came is not noticed",
         "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task", "good exactly if it was stopped",
         ("if !self.is_told {", "if false {")),
        ("whoever hears the stop has ended by itself",
         "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task", "good exactly if it was stopped",
         ("if !self.is_told {", "if true {")),
        ("every stop from outside is a good end",
         "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task", "good exactly if it was stopped",
         ("first.is_none() && ended_early.is_empty() && !has_failed",
          "first.is_none() && !(ended_early.is_empty() && has_failed)")),
        ("a task that failed is hidden", "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task",
         "good exactly if it was stopped", (" && !has_failed", " && (has_failed || !has_failed)")),
        ("no end is good", "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task",
         "good exactly if it was stopped", ("first.is_none() &&", "first.is_some() &&")),
        ("a panic is hidden", "an_end_is_good_exactly_if_a_stop_from_outside_ended_every_task",
         "a panic is no end", ("(!self.is_one_lost).then(", "true.then(")),
        ("a task is named as the reason for a stop from outside",
         "an_end_names_who_ended_by_itself_and_who_was_first", "who was first",
         ("Some(child) if !self.is_asked =>", "Some(child) =>")),
        ("the last one is named as the first", "an_end_names_who_ended_by_itself_and_who_was_first",
         "who was first", ("self.ended_early.first()", "self.ended_early.last()")),
        ("only one task is named", "an_end_names_who_ended_by_itself_and_who_was_first", "each is named once",
         ("if !self.is_told {", "if !self.is_told && self.ended_early.is_empty() {")),
    ],
    WAIT: [
        ("the first failure waits twice as long", "the_first_failure_waits_the_first_wait",
         "wait == ", ("failures.saturating_sub(1)", "failures")),
        ("without a failure the number of doublings is below zero", "the_first_failure_waits_the_first_wait",
         "attempt to subtract with overflow", ("failures.saturating_sub(1)", "failures - 1")),
        ("the wait is doubled past the longest", "each_further_failure_doubles_the_wait_up_to_the_longest",
         "u128::from(wait) == ", ("Some(room) if first <= room =>", "Some(_) if first <= longest =>")),
        ("the number of doublings starts again after 64", "each_further_failure_doubles_the_wait_up_to_the_longest",
         "attempt to shift left with overflow",
         ("match longest.checked_shr(doublings) {", "match Some(longest.wrapping_shr(doublings)) {")),
        ("a loop with an interval of 0 does not pause",
         "a_loop_always_pauses_and_after_a_failure_at_most_five_minutes", "wait != 0",
         ("if interval_secs == 0 { 1 }", "if interval_secs == 0 { 0 }")),
        ("the first failure keeps a long interval",
         "a_loop_always_pauses_and_after_a_failure_at_most_five_minutes", "wait <= 300",
         ("if failures == 0 {", "if failures <= 1 {")),
    ],
    TIMES: [
        ("a short stop has no time for the work", "a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part",
         "the work has three quarters", ("(stop / 4).min(RESERVE)", "(stop / 4).max(RESERVE)")),
        ("a short stop leaves too little for its end",
         "a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part", "and no more",
         ("(stop / 4).min(RESERVE)", "(stop / 5).min(RESERVE)")),
        ("a stop can take longer than a day", "a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part",
         "the parts add up to the limit", ("let stop = stop.min(DAY);", "")),
        ("a nanosecond is lost", "a_stop_takes_its_whole_limit_and_the_work_has_the_greater_part",
         "the parts add up to the limit", ("let last = reserve - count;", "let last = count;")),
        ("the work's own time has no limit", "the_work_can_have_a_time_of_its_own", "the work has its time",
         ("(finish.min(DAY), RESERVE)", "(finish, RESERVE)")),
        ("the end is taken from the work's own time", "the_work_can_have_a_time_of_its_own", "the work has its time",
         ("(finish.min(DAY), RESERVE)", "(finish.min(DAY).saturating_sub(RESERVE), RESERVE)")),
        ("the start has no limit", "each_part_of_the_end_has_its_share", "the start has its limit",
         ("start: start_within.min(DAY)", "start: start_within")),
        ("a client can take the whole last share", "each_part_of_the_end_has_its_share",
         "a client has half of the last share", ("http: last / 2", "http: last")),
        ("the grace period is rounded down", "the_grace_period_is_the_shortest_that_is_enough", "it is enough",
         ("needed.as_secs() + u64::from(needed.subsec_nanos() > 0)", "needed.as_secs()")),
        ("the grace period is rounded up when it is whole", "the_grace_period_is_the_shortest_that_is_enough",
         "and no longer than it has to be", ("u64::from(needed.subsec_nanos() > 0)", "1")),
        ("a pod is told what it has anyway", "the_grace_period_is_the_shortest_that_is_enough",
         "30 seconds are there anyway", ("(seconds > 30)", "(seconds >= 30)")),
        ("the second signal is not heard", "a_second_signal_can_only_shorten_the_time_to_finish", "at the signal",
         ("|hurried| hurried.min(self.finish)", "|_| self.finish")),
        ("a late second signal makes the stop longer", "a_second_signal_can_only_shorten_the_time_to_finish",
         "when its limit is over", ("|hurried| hurried.min(self.finish)", "|hurried| hurried")),
    ],
    REQUESTS: [
        ("no time is left to send the answer", "a_stop_leaves_a_request_its_time_if_that_is_less_than_a_day",
         "with a second for the answer",
         ("Self::OfTheWork(limit.saturating_add(TO_SEND_AN_ANSWER))", "Self::OfTheWork(limit)")),
        ("the end is taken from the requests", "a_stop_leaves_a_request_its_time_if_that_is_less_than_a_day",
         "with a second for the answer",
         ("Self::OfTheWork(limit.saturating_add(TO_SEND_AN_ANSWER))",
          "Self::Whole(limit.saturating_add(TO_SEND_AN_ANSWER))")),
    ],
    BACKOFF: [
        ("the wait has no limit, as it was", "the_wait_is_the_formula_up_to_the_longest_wait",
         "overflow_panic::pow",
         ("    limited(u64::from(counted).pow(4) + 16)\n",
          "    let _ = counted;\n    u64::from(retry_count).pow(4) + 16\n")),
        ("the wait wraps around", "the_wait_is_the_formula_up_to_the_longest_wait", "wait == expected",
         ("    limited(u64::from(counted).pow(4) + 16)\n",
          "    let _ = counted;\n    limited(u64::from(retry_count).wrapping_pow(4).wrapping_add(16))\n")),
        ("the wait stops growing one retry too early", "the_wait_is_the_formula_up_to_the_longest_wait",
         "wait == expected", ("RETRIES_FOR_THE_LONGEST_WAIT: u32 = 310;", "RETRIES_FOR_THE_LONGEST_WAIT: u32 = 309;")),
        ("the random part comes on top of the longest wait", "every_wait_lies_within_its_envelope",
         "wait <= envelope.max_seconds()",
         ("    limited(deterministic_seconds(retry_count) + u64::from(jitter) * u64::from(retry_count))\n",
          "    deterministic_seconds(retry_count) + u64::from(jitter) * u64::from(retry_count)\n")),
        ("a draw can be its limit", "every_draw_is_below_its_limit", "drawn < limit",
         ("(z % u64::from(max)) as u32", "(z % (u64::from(max) + 1)) as u32")),
    ],
}


def kani(crate, harness, workspace):
    """The failed checks of a harness, and None if it is proven."""
    try:
        report = campaigns.kani([crate], "--exact", "--harness", harness, workspace=workspace)
    except campaigns.NoVerdict:
        return ["no verdict"]
    for ended in json.loads(report)["harnesses"]:
        if ended["name"] != harness:
            continue
        if ended["outcome"] == {"kind": "COMPLETED", "verdict": "SUCCESS"}:
            return None
        return sorted({f"{check['description']} in {check['id'].split('.')[0]}"
                       for check in ended["failed_properties"]}) or ["no verdict"]
    return ["no verdict"]


def refused(planting, workspace):
    """Whether this bug is refused as predicted, in this copy of the workspace."""
    (crate, file, module), (bug, harness, check, *edits) = planting
    with with_bug(workspace / "crates" / crate / file, edits):
        failed = kani(crate, f"{module}::{harness}", workspace)
    caught = failed is not None and any(check in one for one in failed)
    print(f"{'refused' if caught else 'NOT AS PREDICTED'}: {bug}\n  {harness}: "
          + ("proven" if failed is None else "; ".join(failed)), flush=True)
    return caught


def main():
    if sys.argv[1:] == ["list"]:
        for (crate, file, _), controls in CONTROLS.items():
            for bug, harness, _, *edits in controls:
                planted((campaigns.WORKSPACE / "crates" / crate / file).read_text(), edits)
                print(f"{crate}: {bug}, refused by {harness}")
        return 0
    crates = sys.argv[1:]
    part = crates.pop() if crates and "/" in crates[-1] else "1/1"
    mine = part_of([(place, control) for place, controls in CONTROLS.items()
                    if not crates or place[0] in crates for control in controls], part)
    with copies(min(int(os.environ.get("KANI_JOBS", "2")), len(mine)), "kani") as made:
        return verdict([control[0] for _, control in mine], each(mine, refused, made))


if __name__ == "__main__":
    sys.exit(main())
