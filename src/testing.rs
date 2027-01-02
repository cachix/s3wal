//! Helpers for inspecting receipt coverage in storage fixtures.
use crate::low_level::Manifest;

pub use crate::manifest::ReceiptCoverage;
pub use crate::writer::now_micros;

pub fn coverage(root: &Manifest) -> ReceiptCoverage {
    root.receipt_coverage
}

pub fn set_coverage(root: &mut Manifest, coverage: ReceiptCoverage) {
    root.receipt_coverage = coverage;
}
