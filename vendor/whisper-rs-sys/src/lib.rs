#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
// intent-hq local change: as a path dependency this crate's warnings are not
// capped the way a registry crate's are; keep the generated bindings quiet.
#![allow(warnings, clippy::all, clippy::pedantic)]

include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
