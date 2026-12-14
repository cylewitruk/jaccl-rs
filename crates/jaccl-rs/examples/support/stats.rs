//! Statistics for repeated hardware measurements.

/// Sort in place and return the midpoint of the two central samples for even counts.
pub fn median(values: &mut [f64]) -> f64 {
    values.sort_unstable_by(f64::total_cmp);
    values[(values.len() - 1) / 2].midpoint(values[values.len() / 2])
}
