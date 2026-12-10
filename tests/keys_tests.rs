use silo::job::ListingSegment;
use silo::keys::{
    MetadataIndexValue, ParsedConcurrencyRequestKey, StatusEnqueueTimeIndexValue, attempt_key,
    attempt_prefix, concurrency_holder_key, concurrency_request_band_start,
    concurrency_request_job_prefix, concurrency_request_job_prefix_start_time_first,
    concurrency_request_key, concurrency_request_key_start_time_first, end_bound,
    floating_limit_state_key, idx_enqueue_time_key, idx_enqueue_time_tenant_prefix,
    idx_metadata_key, idx_status_enqueue_time_candidate_keys, idx_status_enqueue_time_key,
    idx_status_enqueue_time_priority_prefix, idx_status_enqueue_time_segment_prefix,
    idx_status_enqueue_time_tenant_prefix, idx_status_time_key, idx_status_time_prefix,
    job_cancelled_key, job_info_key, job_info_prefix, job_status_key, leased_task_key,
    parse_attempt_key, parse_concurrency_holder_key, parse_concurrency_request_key,
    parse_enqueue_time_index_key, parse_floating_limit_key, parse_job_cancelled_key,
    parse_job_info_key, parse_job_status_key, parse_lease_key, parse_metadata_index_key,
    parse_status_enqueue_time_index_key, parse_status_time_index_key, parse_task_key,
    task_group_prefix, task_key,
};

#[test]
fn status_enqueue_time_index_key_roundtrips_every_component() {
    for segment in ListingSegment::ALL {
        for priority in [0u8, 1, 2, 50, 99] {
            for enqueue_time_ms in [i64::MIN, -2_000, -1, 0, 1, 1_700_000_000_000, i64::MAX] {
                let key =
                    idx_status_enqueue_time_key("tenant1", segment, priority, enqueue_time_ms, "j");
                let parsed = parse_status_enqueue_time_index_key(&key).unwrap_or_else(|| {
                    panic!("key for {segment:?}/{priority}/{enqueue_time_ms} should parse")
                });
                assert_eq!(parsed.tenant, "tenant1");
                assert_eq!(parsed.segment, segment);
                assert_eq!(parsed.priority, priority);
                assert_eq!(parsed.enqueue_time_ms(), enqueue_time_ms);
                assert_eq!(parsed.job_id, "j");
            }
        }
    }
    assert!(
        parse_status_enqueue_time_index_key(&idx_enqueue_time_key("tenant1", 1, "j")).is_none(),
        "an enqueue-time index key must not parse as a status-segmented key"
    );
}

#[test]
fn status_enqueue_time_index_orders_by_segment_priority_then_time_desc_id_asc() {
    // Within one (tenant, segment, priority) prefix: enqueue_time_ms DESC,
    // id ASC, across the sign boundary. Prefixes sort by segment then
    // priority ascending so a scan of one arm never crosses into another.
    type Row = (ListingSegment, u8, i64, &'static str);
    let expected: Vec<Row> = vec![
        (ListingSegment::ScheduledFirst, 0, 5_000, "a"),
        (ListingSegment::ScheduledFirst, 0, -1, "a"),
        (ListingSegment::ScheduledFirst, 1, i64::MAX, "a"),
        (ListingSegment::ScheduledFirst, 1, 5_000, "a"),
        (ListingSegment::ScheduledFirst, 1, 5_000, "b"),
        (ListingSegment::ScheduledFirst, 1, 1, "z"),
        (ListingSegment::ScheduledFirst, 1, 0, "a"),
        (ListingSegment::ScheduledFirst, 1, 0, "b"),
        (ListingSegment::ScheduledFirst, 1, -1, "a"),
        (ListingSegment::ScheduledFirst, 1, -2_000, "a"),
        (ListingSegment::ScheduledFirst, 1, i64::MIN, "a"),
        (ListingSegment::ScheduledFirst, 2, 5_000, "a"),
        (ListingSegment::ScheduledFirst, 99, i64::MIN, "a"),
        (ListingSegment::ScheduledRetry, 0, 5_000, "a"),
        (ListingSegment::Running, 0, 5_000, "a"),
        (ListingSegment::Succeeded, 0, 5_000, "a"),
        (ListingSegment::Failed, 0, 5_000, "a"),
        (ListingSegment::Cancelled, 0, 5_000, "a"),
    ];
    let mut keys: Vec<(Vec<u8>, Row)> = expected
        .iter()
        .map(|&(s, p, t, id)| (idx_status_enqueue_time_key("t", s, p, t, id), (s, p, t, id)))
        .collect();
    keys.sort_by(|a, b| a.0.cmp(&b.0));
    let sorted: Vec<Row> = keys.into_iter().map(|(_, e)| e).collect();
    assert_eq!(
        sorted, expected,
        "key order must equal segment, priority, enqueue_time_ms DESC, id ASC"
    );
}

#[test]
fn status_enqueue_time_index_prefixes_nest_and_scope_scans() {
    let key = idx_status_enqueue_time_key("tenant1", ListingSegment::Failed, 7, 1_000, "job1");
    let in_range =
        |prefix: &[u8]| key.as_slice() >= prefix && key.as_slice() < end_bound(prefix).as_slice();

    assert!(in_range(&idx_status_enqueue_time_tenant_prefix("tenant1")));
    assert!(in_range(&idx_status_enqueue_time_segment_prefix(
        "tenant1",
        ListingSegment::Failed
    )));
    assert!(in_range(&idx_status_enqueue_time_priority_prefix(
        "tenant1",
        ListingSegment::Failed,
        7
    )));

    assert!(!in_range(&idx_status_enqueue_time_tenant_prefix(
        "tenant10"
    )));
    assert!(!in_range(&idx_status_enqueue_time_segment_prefix(
        "tenant1",
        ListingSegment::Running
    )));
    assert!(!in_range(&idx_status_enqueue_time_priority_prefix(
        "tenant1",
        ListingSegment::Failed,
        8
    )));
    assert!(!in_range(&idx_enqueue_time_tenant_prefix("tenant1")));
}

#[test]
fn status_enqueue_time_index_candidate_keys_cover_every_segment() {
    let candidates = idx_status_enqueue_time_candidate_keys("t", 3, 42, "job");
    let segments: Vec<ListingSegment> = candidates
        .iter()
        .map(|k| {
            parse_status_enqueue_time_index_key(k)
                .expect("candidate parses")
                .segment
        })
        .collect();
    assert_eq!(segments, ListingSegment::ALL.to_vec());
    for key in &candidates {
        let parsed = parse_status_enqueue_time_index_key(key).expect("candidate parses");
        assert_eq!(
            (
                parsed.priority,
                parsed.enqueue_time_ms(),
                parsed.job_id.as_str()
            ),
            (3, 42, "job")
        );
    }
}

#[test]
fn status_enqueue_time_index_value_roundtrips_optional_next_attempt() {
    for next in [
        None,
        Some(0),
        Some(-5),
        Some(1_700_000_000_000),
        Some(i64::MIN),
    ] {
        let value = StatusEnqueueTimeIndexValue {
            next_attempt_starts_after_ms: next,
        };
        let decoded = StatusEnqueueTimeIndexValue::decode(&value.encode())
            .unwrap_or_else(|| panic!("value for {next:?} should decode"));
        assert_eq!(decoded, value);
    }
    assert!(
        StatusEnqueueTimeIndexValue::decode(&[1, 2, 3]).is_none(),
        "a malformed value must not decode"
    );
}

#[test]
fn enqueue_time_index_key_roundtrip_across_sign() {
    for enqueue_time_ms in [i64::MIN, -2_000, -1, 0, 1, 1_700_000_000_000, i64::MAX] {
        let key = idx_enqueue_time_key("tenant1", enqueue_time_ms, "job123");
        let parsed = parse_enqueue_time_index_key(&key)
            .unwrap_or_else(|| panic!("key for {enqueue_time_ms} should parse"));
        assert_eq!(parsed.tenant, "tenant1");
        assert_eq!(parsed.job_id, "job123");
        assert_eq!(
            parsed.enqueue_time_ms(),
            enqueue_time_ms,
            "round-trip of enqueue_time_ms {enqueue_time_ms}"
        );
    }
}

#[test]
fn enqueue_time_index_orders_by_time_desc_then_id_asc() {
    // Newest enqueue time first; ties broken by ascending id. Two distinct
    // negative times are included because a zero-clamped inversion would
    // collapse them onto one key.
    let expected: Vec<(i64, &str)> = vec![
        (i64::MAX, "a"),
        (5_000, "a"),
        (5_000, "b"),
        (1, "z"),
        (0, "a"),
        (0, "b"),
        (-1, "a"),
        (-2_000, "a"),
        (i64::MIN, "a"),
    ];
    let mut keys: Vec<(Vec<u8>, (i64, &str))> = expected
        .iter()
        .map(|&(t, id)| (idx_enqueue_time_key("t", t, id), (t, id)))
        .collect();
    keys.sort_by(|a, b| a.0.cmp(&b.0));
    let sorted: Vec<(i64, &str)> = keys.into_iter().map(|(_, e)| e).collect();
    assert_eq!(
        sorted, expected,
        "key order must equal enqueue_time_ms DESC, id ASC"
    );

    let distinct: std::collections::HashSet<Vec<u8>> = expected
        .iter()
        .map(|&(t, id)| idx_enqueue_time_key("t", t, id))
        .collect();
    assert_eq!(distinct.len(), expected.len(), "every key must be distinct");
}

#[test]
fn enqueue_time_index_tenant_prefix_scopes_scan() {
    let prefix = idx_enqueue_time_tenant_prefix("tenant1");
    let end = end_bound(&prefix);
    let inside = idx_enqueue_time_key("tenant1", 1_000, "job1");
    let other_tenant = idx_enqueue_time_key("tenant10", 1_000, "job1");
    assert!(
        inside >= prefix && inside < end,
        "a tenant1 key must fall inside tenant1's prefix range"
    );
    assert!(
        !(other_tenant >= prefix && other_tenant < end),
        "a tenant10 key must fall outside tenant1's prefix range"
    );
    assert!(
        parse_enqueue_time_index_key(&job_info_key("tenant1", "job1")).is_none(),
        "a JOB_INFO key must not parse as an enqueue-time index key"
    );
}

#[test]
fn test_job_info_key_roundtrip() {
    let key = job_info_key("tenant1", "job123");
    let parsed = parse_job_info_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn test_task_key_roundtrip() {
    let key = task_key("group1", 1000, 10, "job123", 1, 1234);
    let parsed = parse_task_key(&key).unwrap();
    assert_eq!(parsed.task_group, "group1");
    assert_eq!(parsed.start_time_ms, 1000);
    assert_eq!(parsed.priority, 10);
    assert_eq!(parsed.job_id, "job123");
    assert_eq!(parsed.attempt, 1);
    assert_eq!(parsed.epoch_ms, 1234);
}

#[test]
fn test_task_key_ordering() {
    // Tasks should sort by task_group, then time, then priority. epoch_ms is the
    // trailing field and must NOT perturb any of those orderings.
    let key1 = task_key("group1", 1000, 10, "job1", 1, 9999);
    let key2 = task_key("group1", 1001, 10, "job2", 1, 0);
    let key3 = task_key("group1", 1000, 20, "job3", 1, 0);
    let key4 = task_key("group2", 500, 5, "job4", 1, 0);

    // group1 < group2
    assert!(key1 < key4);
    // Same group, earlier time comes first (even with a larger epoch_ms)
    assert!(key1 < key2);
    // Same group and time, lower priority comes first (even with larger epoch_ms)
    assert!(key1 < key3);

    // epoch_ms only breaks ties among otherwise-identical keys, and sorts last.
    let early_epoch = task_key("group1", 1000, 10, "job1", 1, 100);
    let late_epoch = task_key("group1", 1000, 10, "job1", 1, 200);
    assert!(early_epoch < late_epoch);
}

#[test]
fn test_status_time_index_ordering() {
    // Newer timestamps should sort FIRST (inverted)
    let key1 = idx_status_time_key("t", "Running", 1000, "job1");
    let key2 = idx_status_time_key("t", "Running", 2000, "job2");

    // key2 has higher timestamp, but should sort BEFORE key1 (newest first)
    assert!(key2 < key1);
}

#[test]
fn test_concurrency_request_key_roundtrip() {
    let key = concurrency_request_key("tenant1", "queue1", 5000, 25, "job42", 3, "a1b2c3d4");
    let parsed = parse_concurrency_request_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.queue, "queue1");
    assert_eq!(parsed.start_time_ms, 5000);
    assert_eq!(parsed.priority, 25);
    assert_eq!(parsed.job_id, "job42");
    assert_eq!(parsed.attempt_number, 3);
    assert_eq!(parsed.suffix, "a1b2c3d4");
    assert_eq!(parsed.request_id(), "job42:3:a1b2c3d4");
}

#[test]
fn test_concurrency_holder_key_roundtrip() {
    let key = concurrency_holder_key("tenant1", "queue1", "task123");
    let parsed = parse_concurrency_holder_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.queue, "queue1");
    assert_eq!(parsed.task_id, "task123");
}

#[test]
fn test_prefix_scanning() {
    // Jobs with same tenant should share a prefix
    let key1 = job_info_key("tenant1", "job1");
    let key2 = job_info_key("tenant1", "job2");
    let prefix = job_info_prefix("tenant1");

    assert!(key1.starts_with(&prefix));
    assert!(key2.starts_with(&prefix));

    // Different tenant should NOT match
    let key3 = job_info_key("tenant2", "job1");
    assert!(!key3.starts_with(&prefix));
}

#[test]
fn test_task_group_prefix_scanning() {
    let key1 = task_key("mygroup", 1000, 10, "job1", 1, 0);
    let key2 = task_key("mygroup", 2000, 20, "job2", 2, 0);
    let prefix = task_group_prefix("mygroup");

    assert!(key1.starts_with(&prefix));
    assert!(key2.starts_with(&prefix));

    let key3 = task_key("othergroup", 1000, 10, "job3", 1, 0);
    assert!(!key3.starts_with(&prefix));
}

#[test]
fn test_special_characters_in_tenant() {
    // Tenants with special characters should work
    let key = job_info_key("tenant/with/slashes", "job123");
    let parsed = parse_job_info_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant/with/slashes");
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn test_metadata_index_roundtrip() {
    let key = idx_metadata_key("tenant1", "env", "production", "job123");
    let parsed = parse_metadata_index_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.key, "env");
    assert_eq!(parsed.value, "production");
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn metadata_index_value_roundtrips_and_reads_an_empty_value_as_absent() {
    for enqueue_time_ms in [i64::MIN, -1, 0, 1, 1_700_000_000_000, i64::MAX] {
        let value = MetadataIndexValue::new(enqueue_time_ms);
        let encoded = value.encode();
        assert_eq!(encoded.len(), 8);
        assert_eq!(MetadataIndexValue::decode(&encoded), Some(value));
    }
    assert_eq!(
        MetadataIndexValue::decode(&[]),
        Some(MetadataIndexValue {
            enqueue_time_ms: None
        })
    );
    assert_eq!(
        MetadataIndexValue {
            enqueue_time_ms: None
        }
        .encode(),
        Vec::<u8>::new()
    );
    assert_eq!(MetadataIndexValue::decode(&[1, 2, 3]), None);
}

#[test]
fn test_status_time_index_roundtrip() {
    let key = idx_status_time_key("tenant1", "Running", 1234567890, "job123");
    let parsed = parse_status_time_index_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.status, "Running");
    assert_eq!(parsed.changed_at_ms(), 1234567890);
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn test_status_time_prefix_scanning() {
    let key1 = idx_status_time_key("tenant1", "Running", 1000, "job1");
    let key2 = idx_status_time_key("tenant1", "Running", 2000, "job2");
    let prefix = idx_status_time_prefix("tenant1", "Running");

    assert!(
        key1.starts_with(&prefix),
        "key1 should start with prefix\nkey1: {:?}\nprefix: {:?}",
        key1,
        prefix
    );
    assert!(
        key2.starts_with(&prefix),
        "key2 should start with prefix\nkey2: {:?}\nprefix: {:?}",
        key2,
        prefix
    );

    // Different status should NOT match
    let key3 = idx_status_time_key("tenant1", "Scheduled", 1000, "job3");
    assert!(
        !key3.starts_with(&prefix),
        "key3 (Scheduled) should NOT start with Running prefix"
    );
}

#[test]
fn test_status_time_prefix_scanning_hyphen_tenant() {
    // Test the exact parameters from the cluster_query_multi_shard_filter_pushdown test
    // which uses tenant "-" and status "Scheduled"
    let key1 = idx_status_time_key("-", "Scheduled", 1000, "s1_scheduled");
    let key2 = idx_status_time_key("-", "Scheduled", 2000, "another_job");
    let prefix = idx_status_time_prefix("-", "Scheduled");

    assert!(
        key1.starts_with(&prefix),
        "key1 should start with prefix\nkey1: {:?}\nprefix: {:?}",
        key1,
        prefix
    );
    assert!(
        key2.starts_with(&prefix),
        "key2 should start with prefix\nkey2: {:?}\nprefix: {:?}",
        key2,
        prefix
    );

    // Different tenant should NOT match
    let key3 = idx_status_time_key("other", "Scheduled", 1000, "job3");
    assert!(
        !key3.starts_with(&prefix),
        "key3 (other tenant) should NOT start with '-' prefix"
    );

    // Different status should NOT match
    let key4 = idx_status_time_key("-", "Running", 1000, "job4");
    assert!(
        !key4.starts_with(&prefix),
        "key4 (Running) should NOT start with Scheduled prefix"
    );
}

#[test]
fn test_job_status_key_roundtrip() {
    let key = job_status_key("tenant1", "job123");
    let parsed = parse_job_status_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn test_job_status_key_different_prefix_than_job_info() {
    // Ensure job_status and job_info keys have different prefixes
    let info_key = job_info_key("tenant1", "job123");
    let status_key = job_status_key("tenant1", "job123");

    // They should have different first bytes (prefix)
    assert_ne!(info_key[0], status_key[0]);

    // parse_job_info_key should NOT parse a job_status_key
    assert!(parse_job_info_key(&status_key).is_none());

    // parse_job_status_key should NOT parse a job_info_key
    assert!(parse_job_status_key(&info_key).is_none());
}

#[test]
fn test_attempt_key_roundtrip() {
    let key = attempt_key("tenant1", "job123", 3);
    let parsed = parse_attempt_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.job_id, "job123");
    assert_eq!(parsed.attempt, 3);
}

#[test]
fn test_attempt_key_ordering() {
    // Attempts for the same job should sort by attempt number
    let key1 = attempt_key("tenant1", "job1", 1);
    let key2 = attempt_key("tenant1", "job1", 2);
    let key3 = attempt_key("tenant1", "job1", 10);

    assert!(key1 < key2);
    assert!(key2 < key3);
}

#[test]
fn test_attempt_prefix_scanning() {
    let key1 = attempt_key("tenant1", "job1", 1);
    let key2 = attempt_key("tenant1", "job1", 2);
    let prefix = attempt_prefix("tenant1", "job1");

    assert!(key1.starts_with(&prefix));
    assert!(key2.starts_with(&prefix));

    // Different job should NOT match
    let key3 = attempt_key("tenant1", "job2", 1);
    assert!(!key3.starts_with(&prefix));
}

#[test]
fn test_lease_key_roundtrip() {
    let key = leased_task_key("task-uuid-12345");
    let parsed = parse_lease_key(&key).unwrap();
    assert_eq!(parsed.task_id, "task-uuid-12345");
}

#[test]
fn test_job_cancelled_key_roundtrip() {
    let key = job_cancelled_key("tenant1", "job123");
    let parsed = parse_job_cancelled_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.job_id, "job123");
}

#[test]
fn test_floating_limit_key_roundtrip() {
    let key = floating_limit_state_key("tenant1", "queue:myqueue");
    let parsed = parse_floating_limit_key(&key).unwrap();
    assert_eq!(parsed.tenant, "tenant1");
    assert_eq!(parsed.queue_key, "queue:myqueue");
}

#[test]
fn test_end_bound_function() {
    // Test basic case: incrementing last byte
    let prefix = vec![0x01, 0x02, 0x03];
    let end = end_bound(&prefix);
    assert_eq!(end, vec![0x01, 0x02, 0x04]); // Incremented last byte

    // Test with 0xFF at end: should carry over
    let prefix2 = vec![0x01, 0x02, 0xFF];
    let end2 = end_bound(&prefix2);
    assert_eq!(end2, vec![0x01, 0x03]); // Carried over

    // Test with multiple 0xFFs: should carry over multiple times
    let prefix3 = vec![0x01, 0xFF, 0xFF];
    let end3 = end_bound(&prefix3);
    assert_eq!(end3, vec![0x02]); // Carried over twice

    // Test all 0xFFs: fallback to appending 0xFF
    let prefix4 = vec![0xFF, 0xFF, 0xFF];
    let end4 = end_bound(&prefix4);
    assert_eq!(end4, vec![0xFF, 0xFF, 0xFF, 0xFF]); // Fallback

    // Verify that keys with prefix are strictly less than end bound
    let key1 = vec![0x01, 0x02, 0x03, 0x00];
    let key2 = vec![0x01, 0x02, 0x03, 0xFF, 0xFF, 0xFF];
    let end_for_prefix = end_bound(&vec![0x01, 0x02, 0x03]);
    assert!(
        key1 < end_for_prefix,
        "key with prefix should be < end_bound"
    );
    assert!(
        key2 < end_for_prefix,
        "key with prefix + 0xFFs should be < end_bound"
    );
}

#[test]
fn test_empty_strings() {
    // Empty tenant should still work
    let key = job_info_key("", "job123");
    let parsed = parse_job_info_key(&key).unwrap();
    assert_eq!(parsed.tenant, "");
    assert_eq!(parsed.job_id, "job123");

    // Empty job_id should still work
    let key2 = job_info_key("tenant1", "");
    let parsed2 = parse_job_info_key(&key2).unwrap();
    assert_eq!(parsed2.tenant, "tenant1");
    assert_eq!(parsed2.job_id, "");
}

#[test]
fn test_special_characters_comprehensive() {
    // Test various special characters that might cause issues
    let special_chars = [
        "tenant/with/slashes",
        "tenant%with%percents",
        "tenant with spaces",
        "tenant\twith\ttabs",
        "tenant\0with\0nulls", // Embedded nulls - storekey should handle these
        "tenant:with:colons",
        "租户名", // Unicode characters
    ];

    for tenant in special_chars {
        let key = job_info_key(tenant, "job123");
        let parsed = parse_job_info_key(&key).unwrap();
        assert_eq!(parsed.tenant, tenant, "Failed for tenant: {:?}", tenant);
        assert_eq!(parsed.job_id, "job123");
    }
}

#[test]
fn test_concurrency_request_ordering() {
    // Requests sort by priority, then start_time, then job_id, then attempt, then suffix
    let key1 = concurrency_request_key("t", "q", 1000, 10, "job1", 1, "aaaa");
    let key2 = concurrency_request_key("t", "q", 2000, 10, "job2", 1, "bbbb");
    let key3 = concurrency_request_key("t", "q", 500, 20, "job3", 1, "cccc");
    let key4 = concurrency_request_key("t", "q", 3000, 5, "job4", 1, "dddd");

    // Same priority, earlier time comes first
    assert!(key1 < key2);
    // Lower priority value comes first, whatever the start times
    assert!(key2 < key3);
    assert!(key4 < key1);
}

#[test]
fn test_concurrency_request_start_time_first_ordering() {
    // Requests sort by start_time, then priority
    let key1 = concurrency_request_key_start_time_first("t", "q", 1000, 10, "job1", 1, "aaaa");
    let key2 = concurrency_request_key_start_time_first("t", "q", 2000, 5, "job2", 1, "bbbb");
    let key3 = concurrency_request_key_start_time_first("t", "q", 1000, 20, "job3", 1, "cccc");

    assert!(key1 < key2);
    assert!(key1 < key3);
    assert!(key3 < key2);

    // Every start-time-first row sorts ahead of priority-ordered rows of priority 1 and up
    let banded = concurrency_request_key("t", "q", 0, 1, "job0", 1, "0000");
    assert!(key2 < banded);
    assert!(concurrency_request_band_start("t", "q", 1) <= banded);
    assert!(key2 < concurrency_request_band_start("t", "q", 1));
}

#[test]
fn test_concurrency_request_key_roundtrip_in_both_orders() {
    for priority in [0u8, 5, 255] {
        for start_time_ms in [0i64, 1_700_000_000_000] {
            let key = concurrency_request_key("t", "q", start_time_ms, priority, "job1", 3, "aaaa");
            let parsed = parse_concurrency_request_key(&key).unwrap();
            assert_eq!(parsed.tenant, "t");
            assert_eq!(parsed.queue, "q");
            assert_eq!(parsed.band, priority);
            assert_eq!(parsed.start_time_ms, start_time_ms as u64);
            assert_eq!(parsed.priority, priority);
            assert_eq!(parsed.job_id, "job1");
            assert_eq!(parsed.attempt_number, 3);
            assert_eq!(parsed.suffix, "aaaa");

            let start_time_first = concurrency_request_key_start_time_first(
                "t",
                "q",
                start_time_ms,
                priority,
                "job1",
                3,
                "aaaa",
            );
            let parsed_start_time_first = parse_concurrency_request_key(&start_time_first).unwrap();
            assert_eq!(parsed_start_time_first.band, 0);
            assert_eq!(
                ParsedConcurrencyRequestKey {
                    band: priority,
                    ..parsed_start_time_first
                },
                parsed
            );
            assert_eq!(key == start_time_first, priority == 0);
        }
    }
}

#[test]
fn test_concurrency_request_job_prefix_start_time_first_scanning() {
    let prefix = concurrency_request_job_prefix_start_time_first("t", "q", 1000, 10, "job1", 1);
    let key = concurrency_request_key_start_time_first("t", "q", 1000, 10, "job1", 1, "aaaa0000");
    assert!(key.starts_with(&prefix));

    let other_job =
        concurrency_request_key_start_time_first("t", "q", 1000, 10, "job2", 1, "aaaa0000");
    let other_attempt =
        concurrency_request_key_start_time_first("t", "q", 1000, 10, "job1", 2, "aaaa0000");
    let priority_ordered = concurrency_request_key("t", "q", 1000, 10, "job1", 1, "aaaa0000");
    assert!(!other_job.starts_with(&prefix));
    assert!(!other_attempt.starts_with(&prefix));
    assert!(!priority_ordered.starts_with(&prefix));

    assert_eq!(
        concurrency_request_job_prefix_start_time_first("t", "q", 1000, 0, "job1", 1),
        concurrency_request_job_prefix("t", "q", 1000, 0, "job1", 1)
    );
}

#[test]
fn test_concurrency_request_job_prefix_scanning() {
    // Keys for the same job should share a job prefix
    let key1 = concurrency_request_key("t", "q", 1000, 10, "job1", 1, "aaaa0000");
    let key2 = concurrency_request_key("t", "q", 1000, 10, "job1", 1, "bbbb1111");
    let prefix = concurrency_request_job_prefix("t", "q", 1000, 10, "job1", 1);

    assert!(
        key1.starts_with(&prefix),
        "key1 should start with job prefix"
    );
    assert!(
        key2.starts_with(&prefix),
        "key2 should start with job prefix"
    );

    // Different job should NOT match
    let key3 = concurrency_request_key("t", "q", 1000, 10, "job2", 1, "cccc2222");
    assert!(
        !key3.starts_with(&prefix),
        "key3 (different job) should NOT start with job1 prefix"
    );

    // Different attempt should NOT match
    let key4 = concurrency_request_key("t", "q", 1000, 10, "job1", 2, "dddd3333");
    assert!(
        !key4.starts_with(&prefix),
        "key4 (different attempt) should NOT start with attempt 1 prefix"
    );
}

#[test]
fn test_parse_wrong_prefix_returns_none() {
    let job_key = job_info_key("tenant", "job");

    // All other parsers should return None for a job_info key
    assert!(parse_job_status_key(&job_key).is_none());
    assert!(parse_status_time_index_key(&job_key).is_none());
    assert!(parse_metadata_index_key(&job_key).is_none());
    assert!(parse_task_key(&job_key).is_none());
    assert!(parse_lease_key(&job_key).is_none());
    assert!(parse_attempt_key(&job_key).is_none());
    assert!(parse_concurrency_request_key(&job_key).is_none());
    assert!(parse_concurrency_holder_key(&job_key).is_none());
    assert!(parse_job_cancelled_key(&job_key).is_none());
    assert!(parse_floating_limit_key(&job_key).is_none());
}

#[test]
fn test_parse_empty_slice_returns_none() {
    let empty: &[u8] = &[];

    assert!(parse_job_info_key(empty).is_none());
    assert!(parse_job_status_key(empty).is_none());
    assert!(parse_task_key(empty).is_none());
    assert!(parse_attempt_key(empty).is_none());
    assert!(parse_lease_key(empty).is_none());
    assert!(parse_job_cancelled_key(empty).is_none());
    assert!(parse_floating_limit_key(empty).is_none());
}

#[test]
fn test_large_numeric_values() {
    // Test with large timestamp values near u64::MAX
    let large_time: i64 = i64::MAX;
    let key = task_key("group", large_time, 255, "job", u32::MAX, large_time);
    let parsed = parse_task_key(&key).unwrap();
    assert_eq!(parsed.start_time_ms, large_time as u64);
    assert_eq!(parsed.priority, 255);
    assert_eq!(parsed.attempt, u32::MAX);
    assert_eq!(parsed.epoch_ms, large_time as u64);
}

#[test]
fn test_task_key_lookup_prefix_matches_any_epoch() {
    // The identity prefix (omitting epoch_ms) must be a proper prefix of the
    // full key regardless of which epoch_ms the task carries — that's what lets
    // status-driven lookups find a task without knowing its epoch.
    let prefix = silo::keys::task_key_lookup_prefix("group1", 1000, 10, "job123", 1);
    let key_a = task_key("group1", 1000, 10, "job123", 1, 0);
    let key_b = task_key("group1", 1000, 10, "job123", 1, 9_999_999);
    assert!(key_a.starts_with(&prefix));
    assert!(key_b.starts_with(&prefix));

    // A different identity must NOT match the prefix.
    let other = task_key("group1", 1000, 10, "job124", 1, 0);
    assert!(!other.starts_with(&prefix));
}

#[test]
fn test_task_group_time_prefix_bounds_start_times() {
    use silo::keys::{end_bound, task_group_prefix, task_group_time_prefix};
    // The time prefix is a prefix of every key in the group at that start
    // time and sorts after every key with an earlier one, so a scan from it
    // reads exactly the rows at or after that time.
    let at = task_group_time_prefix("group1", 1000);
    assert!(at >= task_group_prefix("group1"));
    assert!(at < end_bound(&task_group_prefix("group1")));
    assert!(task_key("group1", 1000, 0, "", 0, 0).starts_with(&at));
    assert!(task_key("group1", 1000, 255, "zzz", u32::MAX, i64::MAX).starts_with(&at));
    assert!(task_key("group1", 999, 255, "zzz", u32::MAX, i64::MAX) < at);
    assert!(task_key("group1", 1001, 0, "", 0, 0) > at);
    assert!(!task_key("group2", 1000, 0, "a", 1, 0).starts_with(&at));
    assert_eq!(
        task_group_time_prefix("group1", -5),
        task_group_time_prefix("group1", 0)
    );
}

#[test]
fn test_refresh_task_key_roundtrip_and_prefixes() {
    use silo::keys::{
        parse_refresh_task_key, refresh_task_group_prefix, refresh_task_key,
        refresh_task_tenant_prefix, refresh_tasks_prefix,
    };
    let key = refresh_task_key("emails", "tenant-a", "queue/one");
    let parsed = parse_refresh_task_key(&key).expect("parse refresh task key");
    assert_eq!(parsed.task_group, "emails");
    assert_eq!(parsed.tenant, "tenant-a");
    assert_eq!(parsed.queue_key, "queue/one");

    assert!(key.starts_with(&refresh_tasks_prefix()));
    assert!(key.starts_with(&refresh_task_group_prefix("emails")));
    assert!(key.starts_with(&refresh_task_tenant_prefix("emails", "tenant-a")));
    assert!(!key.starts_with(&refresh_task_group_prefix("email")));
    assert!(parse_refresh_task_key(&floating_limit_state_key("tenant-a", "queue/one")).is_none());
}

#[test]
fn test_refresh_task_key_edge_strings_and_foreign_input() {
    use silo::keys::{parse_refresh_task_key, refresh_task_group_prefix, refresh_task_key};
    for (group, tenant, queue) in [("", "", ""), ("g\0x", "t\0", "q"), ("g", "-", "a/b:c")] {
        let key = refresh_task_key(group, tenant, queue);
        let parsed = parse_refresh_task_key(&key).expect("roundtrip");
        assert_eq!(
            (
                parsed.task_group.as_str(),
                parsed.tenant.as_str(),
                parsed.queue_key.as_str()
            ),
            (group, tenant, queue)
        );
        assert!(key.starts_with(&refresh_task_group_prefix(group)));
    }
    // An embedded NUL is escaped, so a group is never a prefix of a longer group.
    assert!(!refresh_task_key("g\0x", "t", "q").starts_with(&refresh_task_group_prefix("g")));
    assert!(!refresh_task_key("gx", "t", "q").starts_with(&refresh_task_group_prefix("g")));
    assert!(parse_refresh_task_key(&[]).is_none());
    assert!(parse_refresh_task_key(&job_info_key("t", "j")).is_none());
    assert!(parse_refresh_task_key(&task_key("g", 1, 0, "j", 1, 1)).is_none());
}

#[test]
fn drain_row_keys_order_by_tenant_then_enqueue_time_asc_then_id() {
    use silo::keys::{drain_info_key, drain_status_key};
    // Oldest enqueue first, negative times included; ties broken by id.
    type Row = (&'static str, i64, &'static str);
    let expected: Vec<Row> = vec![
        ("t", i64::MIN, "a"),
        ("t", -2_000, "a"),
        ("t", -1, "z"),
        ("t", 0, "a"),
        ("t", 0, "b"),
        ("t", 1, "a"),
        ("t", 5_000, "a"),
        ("t", 5_000, "b"),
        ("t", i64::MAX, "a"),
        ("u", 0, "a"),
    ];
    type KeyFn = fn(&str, i64, &str) -> Vec<u8>;
    let families: [KeyFn; 2] = [drain_status_key, drain_info_key];
    for key_fn in families {
        let mut keys: Vec<(Vec<u8>, Row)> = expected
            .iter()
            .map(|&(tenant, t, id)| (key_fn(tenant, t, id), (tenant, t, id)))
            .collect();
        keys.reverse();
        keys.sort_by(|a, b| a.0.cmp(&b.0));
        let sorted: Vec<Row> = keys.into_iter().map(|(_, e)| e).collect();
        assert_eq!(
            sorted, expected,
            "key order must equal tenant, enqueue_time_ms ASC, id ASC"
        );
    }
}

#[test]
fn drain_row_key_roundtrips_and_families_do_not_overlap() {
    use silo::keys::{drain_info_key, drain_status_key, parse_drain_row_key, prefix};
    for enqueue_time_ms in [i64::MIN, -1, 0, 1_700_000_000_000, i64::MAX] {
        let status = drain_status_key("tenant", enqueue_time_ms, "job-1");
        let info = drain_info_key("tenant", enqueue_time_ms, "job-1");
        assert_ne!(status, info);
        for (family, key) in [(prefix::DRAIN_STATUS, &status), (prefix::DRAIN_INFO, &info)] {
            let parsed = parse_drain_row_key(family, key).expect("parse drain row key");
            assert_eq!(parsed.tenant, "tenant");
            assert_eq!(parsed.enqueue_time_ms, enqueue_time_ms);
            assert_eq!(parsed.job_id, "job-1");
        }
        assert!(parse_drain_row_key(prefix::DRAIN_INFO, &status).is_none());
        assert!(parse_drain_row_key(prefix::DRAIN_STATUS, &info).is_none());
    }
}
