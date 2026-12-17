//! Protobuf wire helpers and application-owned admission interfaces.
//!
//! Adapted from `byx-darwin/rust-lib-template` at `57b38579c589690bc21d887c73f61d47d2e6a6a2`
//! under the workspace's MIT license.

#![forbid(unsafe_code)]
#![allow(
    clippy::multiple_crate_versions,
    reason = "The workspace's prost-derive and prost-build require different Syn majors"
)]

pub mod protobuf;
pub mod rate_limit;
