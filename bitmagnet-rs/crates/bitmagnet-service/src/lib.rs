//! What the web UI can ask, as functions from a typed request to a typed answer.
//!
//! This crate knows neither HTTP nor GraphQL. A transport reads a request, calls a function here
//! and writes the answer.

pub mod file_search_client;
pub mod lane_c;
pub mod lane_s;
pub mod present;
pub mod runtime;
pub mod search;
pub mod times;
pub mod torrents;
