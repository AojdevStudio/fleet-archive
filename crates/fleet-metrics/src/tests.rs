use super::*;
use proptest::prelude::*;

proptest! {
    #[test]
    fn accepts_only_current_ordered_samples(
        seq in 0_u64..20, ts_ms in 0_u64..25_000, cpu_pct in -10_i32..111,
        version in 0_u8..3, same_machine in any::<bool>(),
    ) {
        let sample = Sample {
            v: version, host: if same_machine { "one" } else { "two" }.into(),
            seq, ts_ms, cpu_pct: cpu_pct.into(), available_bytes: 0, disk_free_bytes: 0,
        };
        let expected = version == 1 && same_machine && seq > 8 && ts_ms > 11_000
            && ts_ms.abs_diff(12_000) <= 3_000 && (0..=100).contains(&cpu_pct);
        prop_assert_eq!(sample.validate("one", 12_000, 8, 11_000).is_ok(), expected);
    }
}

#[test]
fn only_loopback_and_tailnet_ranges_pass_address_filter() -> anyhow::Result<()> {
    for ip in ["127.0.0.1", "::1", "100.64.0.0", "100.127.255.255", "fd7a:115c:a1e0::1"] {
        assert!(endpoint::allowed(ip.parse()?), "{ip}");
    }
    for ip in [
        "0.0.0.0",
        "::",
        "192.168.1.4",
        "100.63.255.255",
        "100.128.0.0",
        "fd7a:115c:a1e1::1",
    ] {
        assert!(!endpoint::allowed(ip.parse()?), "{ip}");
    }
    Ok(())
}
