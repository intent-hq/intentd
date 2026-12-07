//! Keeping a lease ([`LeaseKeeper`], from `intent_store`): renewed in the
//! background, with a [`LeaseFence`] that fires once it is lost. Used by the
//! job runner (`crate::jobs`) and the other lease holders.

pub use intent_store::{LeaseFence, LeaseKeeper};
