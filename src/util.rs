//! Small shared helpers.

/// Render a byte count the way an operator reads one.
///
/// Binary units, because every Iceberg property that names a size
/// (`write.target-file-size-bytes`, `commit.manifest.target-size-bytes`) is
/// documented in them, and a report that said "512 MB" next to a configured
/// `536870912` would invite the reader to check the arithmetic.
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

    if bytes < 1024 {
        return format!("{bytes} B");
    }

    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }

    if value >= 100.0 {
        format!("{value:.0} {}", UNITS[unit])
    } else if value >= 10.0 {
        format!("{value:.1} {}", UNITS[unit])
    } else {
        format!("{value:.2} {}", UNITS[unit])
    }
}

/// Render a duration in its two largest units, so a threshold of 90 minutes
/// does not read as an hour.
pub fn human_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    let (large, unit, small, below) = match secs {
        s if s < 60 => return format!("{s}s"),
        s if s < 3600 => (s / 60, "m", s % 60, "s"),
        s if s < 86400 => (s / 3600, "h", s % 3600 / 60, "m"),
        s => (s / 86400, "d", s % 86400 / 3600, "h"),
    };
    match small {
        0 => format!("{large}{unit}"),
        small => format!("{large}{unit} {small}{below}"),
    }
}

/// Render a fraction of one as a percentage, with a decimal when it has one:
/// 74.6% held against 75% must not read as 75% against 75%.
pub fn human_ratio(ratio: f64) -> String {
    let tenths = (ratio * 1000.0).round();
    if tenths % 10.0 == 0.0 {
        format!("{:.0}%", tenths / 10.0)
    } else {
        format!("{:.1}%", tenths / 10.0)
    }
}

/// `1 catalog`, `2 catalogs`.
pub fn plural(n: usize, noun: &str) -> String {
    if n == 1 {
        format!("{n} {noun}")
    } else {
        format!("{n} {noun}s")
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn counts_read_as_english() {
        assert_eq!(super::plural(1, "catalog"), "1 catalog");
        assert_eq!(super::plural(0, "rule"), "0 rules");
        assert_eq!(super::plural(3, "rule"), "3 rules");
    }

    use super::*;
    use std::time::Duration;

    #[test]
    fn bytes_render_in_binary_units() {
        assert_eq!(human_bytes(0), "0 B");
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1024), "1.00 KiB");
        assert_eq!(human_bytes(536_870_912), "512 MiB");
        assert_eq!(human_bytes(1_073_741_824), "1.00 GiB");
    }

    #[test]
    fn byte_precision_shrinks_as_the_number_grows() {
        // Three significant figures throughout: "1.00 KiB" and "512 MiB" are
        // both readable, "512.00 MiB" is noise.
        assert_eq!(human_bytes(1536), "1.50 KiB");
        assert_eq!(human_bytes(10 * 1024), "10.0 KiB");
        assert_eq!(human_bytes(100 * 1024), "100 KiB");
    }

    #[test]
    fn ratios_keep_the_decimal_that_decides() {
        assert_eq!(human_ratio(0.75), "75%");
        assert_eq!(human_ratio(0.746), "74.6%");
        assert_eq!(human_ratio(0.0), "0%");
        assert_eq!(human_ratio(1.0), "100%");
    }

    #[test]
    fn durations_render_in_their_two_largest_units() {
        assert_eq!(human_duration(Duration::from_secs(0)), "0s");
        assert_eq!(human_duration(Duration::from_secs(45)), "45s");
        assert_eq!(human_duration(Duration::from_secs(3600)), "1h");
        assert_eq!(human_duration(Duration::from_secs(5400)), "1h 30m");
        assert_eq!(human_duration(Duration::from_secs(61)), "1m 1s");
        assert_eq!(human_duration(Duration::from_secs(7 * 86400)), "7d");
        assert_eq!(human_duration(Duration::from_secs(36 * 3600)), "1d 12h");
    }
}
