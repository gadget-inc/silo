use silo::factory::ShardFactory;
use silo::gubernator::MockGubernatorClient;
use silo::job_store_shard::JobStoreShard;
use silo::settings::{
    AppConfig, Backend, DatabaseConfig, DatabaseTemplate, GubernatorSettings, LoggingConfig,
    WalConfig, WebUiConfig, expand_env_vars_for_test,
};
use silo::shard_range::{ShardId, ShardMap, ShardRange};
use silo::storage::resolve_object_store;
use std::time::Duration;

/// Create SlateDB settings with a fast flush interval for tests
fn fast_flush_slatedb_settings() -> slatedb::config::Settings {
    slatedb::config::Settings {
        flush_interval: Some(Duration::from_millis(10)),
        ..Default::default()
    }
}

#[silo::test]
async fn open_fs_db_from_config() {
    let tmp = tempfile::tempdir().unwrap();

    let cfg = AppConfig {
        server: Default::default(),
        coordination: Default::default(),
        tenancy: silo::settings::TenancyConfig { enabled: false },
        gubernator: GubernatorSettings::default(),
        webui: WebUiConfig::default(),
        logging: LoggingConfig::default(),
        metrics: silo::settings::MetricsConfig::default(),
        database: DatabaseTemplate {
            backend: Backend::Fs,
            path: tmp.path().join("%shard%").to_string_lossy().to_string(),
            ..Default::default()
        },
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let factory = ShardFactory::new(cfg.database.clone(), rate_limiter, None);
    let shard_map = ShardMap::create_initial(1).expect("create shard map");
    let shard_id = shard_map.shards()[0].id;
    let shard = factory
        .open(&shard_id, &ShardRange::full())
        .await
        .expect("open shard");

    shard.db().put(b"k", b"v").await.expect("put");
    shard.db().flush().await.expect("flush");
    let got = shard.db().get(b"k").await.expect("get");
    assert_eq!(got.unwrap(), slatedb::bytes::Bytes::from_static(b"v"));
}

/// Helper to check if a directory exists and has files in it
async fn dir_has_files(path: &std::path::Path) -> bool {
    if !path.exists() {
        return false;
    }
    match tokio::fs::read_dir(path).await {
        Ok(mut entries) => entries.next_entry().await.ok().flatten().is_some(),
        Err(_) => false,
    }
}

#[silo::test]
async fn shard_with_local_wal_has_wal_close_config() {
    // When opening a shard with local WAL storage, the shard should have a WAL close config
    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();

    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: data_dir.path().to_string_lossy().to_string(),
        wal: Some(WalConfig {
            backend: Backend::Fs,
            path: wal_dir.path().to_string_lossy().to_string(),
        }),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");

    // Verify WAL close config is present
    let wal_config = shard.wal_close_config();
    assert!(wal_config.is_some(), "shard should have WAL close config");
    let wal_config = wal_config.unwrap();
    assert!(wal_config.flush_on_close, "flush_on_close should be true");
    assert!(
        wal_config
            .path
            .contains(wal_dir.path().to_string_lossy().as_ref()),
        "WAL path should match configured path"
    );
}

#[silo::test]
async fn shard_without_local_wal_has_no_wal_close_config() {
    // When opening a shard without WAL config, there should be no WAL close config
    let data_dir = tempfile::tempdir().unwrap();

    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: data_dir.path().to_string_lossy().to_string(),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");

    assert!(
        shard.wal_close_config().is_none(),
        "shard should not have WAL close config"
    );
}

#[silo::test]
async fn close_with_flush_wal_removes_local_wal_directory() {
    // When closing a shard with apply_wal_on_close=true, the local WAL directory should be removed
    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();
    let wal_path = wal_dir.path().to_path_buf();

    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: data_dir.path().to_string_lossy().to_string(),
        wal: Some(WalConfig {
            backend: Backend::Fs,
            path: wal_dir.path().to_string_lossy().to_string(),
        }),
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");

    // Write some data to ensure WAL has content
    shard
        .db()
        .put(b"test_key", b"test_value")
        .await
        .expect("put");

    // After writing, the WAL directory should have files
    assert!(
        dir_has_files(&wal_path).await,
        "WAL directory should have files after write"
    );

    // Close the shard - this should flush to SST and remove WAL
    shard.close().await.expect("close shard");

    // WAL directory should be removed
    assert!(
        !wal_path.exists(),
        "WAL directory should be removed after close"
    );
}

#[silo::test]
async fn close_without_flush_wal_preserves_local_wal_directory() {
    // When closing a shard with apply_wal_on_close=false, the local WAL directory should remain
    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();
    let wal_path = wal_dir.path().to_path_buf();

    let cfg = DatabaseConfig {
        name: "test".to_string(),
        backend: Backend::Fs,
        path: data_dir.path().to_string_lossy().to_string(),
        wal: Some(WalConfig {
            backend: Backend::Fs,
            path: wal_dir.path().to_string_lossy().to_string(),
        }),
        apply_wal_on_close: false, // Disable apply on close
        slatedb: Some(fast_flush_slatedb_settings()),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
        .await
        .expect("open shard");

    // Write some data
    shard
        .db()
        .put(b"test_key", b"test_value")
        .await
        .expect("put");

    // Close the shard without apply on close
    shard.close().await.expect("close shard");

    // WAL directory should still exist (though its contents may vary)
    // Note: we can't guarantee files exist because SlateDB may still clean up on close
    // but the directory itself won't be explicitly deleted by our code
    assert!(
        wal_path.exists(),
        "WAL directory should still exist after close without flush"
    );
}

#[silo::test]
async fn data_persists_after_close_with_flush_and_reopen() {
    // Data written before close should be accessible after reopening from a fresh state
    // This simulates the shard being reopened on a different node
    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();
    let data_path = data_dir.path().to_path_buf();

    // First: Open shard, write data, and close with flush
    {
        let cfg = DatabaseConfig {
            name: "test".to_string(),
            backend: Backend::Fs,
            path: data_dir.path().to_string_lossy().to_string(),
            wal: Some(WalConfig {
                backend: Backend::Fs,
                path: wal_dir.path().to_string_lossy().to_string(),
            }),
            slatedb: Some(fast_flush_slatedb_settings()),
            ..Default::default()
        };

        let rate_limiter = MockGubernatorClient::new_arc();
        let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
            .await
            .expect("open shard");

        // Write multiple keys
        shard.db().put(b"key1", b"value1").await.expect("put key1");
        shard.db().put(b"key2", b"value2").await.expect("put key2");
        shard.db().put(b"key3", b"value3").await.expect("put key3");

        // Close with flush - this flushes to SST and removes WAL
        shard.close().await.expect("close shard");
    }

    // Second: Reopen the shard WITHOUT the local WAL directory
    // (simulating opening on a new node that only has access to object storage)
    {
        // Create a new WAL directory (simulating a new node)
        let new_wal_dir = tempfile::tempdir().unwrap();

        let cfg = DatabaseConfig {
            name: "test".to_string(),
            backend: Backend::Fs,
            path: data_path.to_string_lossy().to_string(),
            wal: Some(WalConfig {
                backend: Backend::Fs,
                path: new_wal_dir.path().to_string_lossy().to_string(),
            }),
            slatedb: Some(fast_flush_slatedb_settings()),
            ..Default::default()
        };

        let rate_limiter = MockGubernatorClient::new_arc();
        let shard = JobStoreShard::open(&cfg, rate_limiter, None, ShardRange::full())
            .await
            .expect("reopen shard");

        // Verify all data is accessible
        let v1 = shard.db().get(b"key1").await.expect("get key1");
        let v2 = shard.db().get(b"key2").await.expect("get key2");
        let v3 = shard.db().get(b"key3").await.expect("get key3");

        assert_eq!(v1, Some(slatedb::bytes::Bytes::from_static(b"value1")));
        assert_eq!(v2, Some(slatedb::bytes::Bytes::from_static(b"value2")));
        assert_eq!(v3, Some(slatedb::bytes::Bytes::from_static(b"value3")));
    }
}

#[silo::test]
async fn factory_close_all_flushes_all_shards_wal() {
    // Test that close_all flushes WAL for all shards
    let data_dir = tempfile::tempdir().unwrap();
    let wal_dir = tempfile::tempdir().unwrap();

    let template = DatabaseTemplate {
        backend: Backend::Fs,
        path: data_dir
            .path()
            .join("%shard%")
            .to_string_lossy()
            .to_string(),
        wal: Some(WalConfig {
            backend: Backend::Fs,
            path: wal_dir.path().join("%shard%").to_string_lossy().to_string(),
        }),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let factory = ShardFactory::new(template, rate_limiter, None);

    // Create ShardMap and open multiple shards
    let shard_map = ShardMap::create_initial(2).expect("create shard map");
    let shard0_id = shard_map.shards()[0].id;
    let shard1_id = shard_map.shards()[1].id;
    let shard0 = factory
        .open(&shard0_id, &ShardRange::full())
        .await
        .expect("open shard 0");
    let shard1 = factory
        .open(&shard1_id, &ShardRange::full())
        .await
        .expect("open shard 1");

    // Write to both
    shard0.db().put(b"key0", b"value0").await.expect("put 0");
    shard1.db().put(b"key1", b"value1").await.expect("put 1");

    // Both WAL directories should exist (using UUID paths now)
    let wal_path_0 = wal_dir.path().join(shard0_id.to_string());
    let wal_path_1 = wal_dir.path().join(shard1_id.to_string());
    assert!(wal_path_0.exists(), "shard 0 WAL should exist");
    assert!(wal_path_1.exists(), "shard 1 WAL should exist");

    // Close all
    factory.close_all().await.expect("close all shards");

    // Both WAL directories should be removed
    assert!(!wal_path_0.exists(), "shard 0 WAL should be removed");
    assert!(!wal_path_1.exists(), "shard 1 WAL should be removed");
}

#[silo::test]
async fn wal_config_is_local_storage_detection() {
    // Test that is_local_storage() correctly identifies local storage backends
    let fs_wal = WalConfig {
        backend: Backend::Fs,
        path: "/tmp/wal".to_string(),
    };
    assert!(fs_wal.is_local_storage(), "Fs backend should be local");

    let memory_wal = WalConfig {
        backend: Backend::Memory,
        path: "memory-wal".to_string(),
    };
    assert!(
        !memory_wal.is_local_storage(),
        "Memory backend should not be local"
    );

    let s3_wal = WalConfig {
        backend: Backend::S3,
        path: "s3://bucket/wal".to_string(),
    };
    assert!(!s3_wal.is_local_storage(), "S3 backend should not be local");

    let url_wal = WalConfig {
        backend: Backend::Url,
        path: "gs://bucket/wal".to_string(),
    };
    assert!(
        !url_wal.is_local_storage(),
        "Url backend should not be local"
    );
}

#[silo::test]
fn expand_env_vars_no_vars() {
    let input = "hello world";
    assert_eq!(expand_env_vars_for_test(input), "hello world");
}

#[silo::test]
fn expand_env_vars_simple_var() {
    // SAFETY: Test runs single-threaded and uses a unique env var name
    unsafe { std::env::set_var("TEST_SILO_VAR", "test_value") };
    let input = "prefix-${TEST_SILO_VAR}-suffix";
    assert_eq!(expand_env_vars_for_test(input), "prefix-test_value-suffix");
    unsafe { std::env::remove_var("TEST_SILO_VAR") };
}

#[silo::test]
fn expand_env_vars_missing_var() {
    // SAFETY: Test runs single-threaded and uses a unique env var name
    unsafe { std::env::remove_var("TEST_SILO_MISSING") };
    let input = "prefix-${TEST_SILO_MISSING}-suffix";
    assert_eq!(expand_env_vars_for_test(input), "prefix--suffix");
}

#[silo::test]
fn expand_env_vars_default_value_used() {
    // SAFETY: Test runs single-threaded and uses a unique env var name
    unsafe { std::env::remove_var("TEST_SILO_DEFAULT") };
    let input = "prefix-${TEST_SILO_DEFAULT:-fallback}-suffix";
    assert_eq!(expand_env_vars_for_test(input), "prefix-fallback-suffix");
}

#[silo::test]
fn expand_env_vars_default_value_not_used() {
    // SAFETY: Test runs single-threaded and uses a unique env var name
    unsafe { std::env::set_var("TEST_SILO_DEFAULT2", "actual_value") };
    let input = "prefix-${TEST_SILO_DEFAULT2:-fallback}-suffix";
    assert_eq!(
        expand_env_vars_for_test(input),
        "prefix-actual_value-suffix"
    );
    unsafe { std::env::remove_var("TEST_SILO_DEFAULT2") };
}

#[silo::test]
fn expand_env_vars_multiple_vars() {
    // SAFETY: Test runs single-threaded and uses unique env var names
    unsafe {
        std::env::set_var("TEST_SILO_A", "aaa");
        std::env::set_var("TEST_SILO_B", "bbb");
    }
    let input = "${TEST_SILO_A}:${TEST_SILO_B}";
    assert_eq!(expand_env_vars_for_test(input), "aaa:bbb");
    unsafe {
        std::env::remove_var("TEST_SILO_A");
        std::env::remove_var("TEST_SILO_B");
    }
}

#[silo::test]
fn expand_env_vars_unclosed_brace() {
    let input = "prefix-${UNCLOSED-suffix";
    // Malformed syntax is kept as-is
    assert_eq!(expand_env_vars_for_test(input), "prefix-${UNCLOSED-suffix");
}

#[silo::test]
fn expand_env_vars_dollar_without_brace() {
    let input = "cost is $50";
    assert_eq!(expand_env_vars_for_test(input), "cost is $50");
}

#[silo::test]
fn expand_env_vars_real_k8s_example() {
    // SAFETY: Test runs single-threaded and uses a unique env var name
    unsafe { std::env::set_var("POD_IP", "10.0.0.5") };
    let input = "${POD_IP}:7450";
    assert_eq!(expand_env_vars_for_test(input), "10.0.0.5:7450");
    unsafe { std::env::remove_var("POD_IP") };
}

#[silo::test]
fn resolve_object_store_fs_creates_directory() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("new_subdir");

    // Directory doesn't exist yet
    assert!(!path.exists());

    let result = resolve_object_store(&Backend::Fs, &path.to_string_lossy());
    assert!(result.is_ok());

    // Directory should now exist
    assert!(path.exists());
}

#[silo::test]
fn resolve_object_store_fs_canonicalizes_path() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().to_string_lossy().to_string();

    let result = resolve_object_store(&Backend::Fs, &path).unwrap();

    // Root path should not contain ".." or "." and should be absolute
    // (canonical_path is empty for LocalFileSystem since the root is set in the prefix)
    assert!(result.root_path.starts_with('/'));
    assert!(!result.root_path.contains(".."));
}

#[silo::test]
fn resolve_object_store_memory_returns_same_path() {
    let result = resolve_object_store(&Backend::Memory, "my-test-path").unwrap();

    // Memory backend should return the path as-is
    assert_eq!(result.canonical_path, "my-test-path");
}

/// Memory shards under one root must share a single in-memory store — like a
/// real object store, where every shard from one template lives in one bucket.
/// Multi-shard operations (clone/split, close-then-reopen) depend on later
/// resolutions of the same root seeing earlier resolutions' writes. Distinct
/// roots stay isolated so unrelated factories don't bleed state.
#[silo::test]
fn resolve_object_store_memory_shares_store_per_root() {
    let root = format!("shared-root-{}", ShardId::new());
    let first = resolve_object_store(&Backend::Memory, &root).unwrap();
    let second = resolve_object_store(&Backend::Memory, &root).unwrap();
    assert!(
        std::sync::Arc::ptr_eq(&first.store, &second.store),
        "resolving the same Memory root twice must return the same store"
    );

    let other =
        resolve_object_store(&Backend::Memory, &format!("other-root-{}", ShardId::new())).unwrap();
    assert!(
        !std::sync::Arc::ptr_eq(&first.store, &other.store),
        "distinct Memory roots must resolve to distinct stores"
    );
}

#[silo::test]
fn parse_toml_with_full_slatedb_settings() {
    // Test that TOML config with full [database.slatedb] section parses correctly
    // Note: SlateDB's Settings requires all fields when deserializing via TOML/serde
    // because it doesn't use #[serde(default)] on individual fields
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.slatedb]
flush_interval = "50ms"
manifest_poll_interval = "1s"
manifest_update_timeout = "300s"
min_filter_keys = 1000
l0_sst_size_bytes = 33554432
l0_max_ssts = 4
max_unflushed_bytes = 536870912

[database.slatedb.compactor_options]
poll_interval = "5s"
manifest_update_timeout = "300s"
max_sst_size = 268435456
max_concurrent_compactions = 4

[database.slatedb.object_store_cache_options]
max_cache_size_bytes = 17179869184
part_size_bytes = 4194304
cache_puts = false
scan_interval = "3600s"
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");

    // Verify the slatedb settings were parsed
    let slatedb_settings = cfg
        .database
        .slatedb
        .expect("slatedb settings should be present");
    assert_eq!(
        slatedb_settings.flush_interval,
        Some(std::time::Duration::from_millis(50))
    );
    assert_eq!(slatedb_settings.l0_sst_size_bytes, 33554432);
    assert_eq!(slatedb_settings.l0_max_ssts, 4);
    assert!(
        slatedb_settings.compactor_options.is_some(),
        "[compactor_options] in TOML should enable the embedded compactor"
    );
}

#[silo::test]
fn parse_toml_without_slatedb_settings() {
    // Test that TOML config without [database.slatedb] section still works
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");

    // slatedb should be None when not specified
    assert!(cfg.database.slatedb.is_none());
    assert_eq!(
        cfg.database.concurrency_reconcile_interval_ms, 5000,
        "missing concurrency_reconcile_interval_ms should use default"
    );
}

#[silo::test]
fn parse_toml_query_guardrail_defaults() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");

    assert_eq!(cfg.server.max_result_bytes, 64 * 1024 * 1024);
    assert_eq!(cfg.server.max_concurrent_statements, 8);
    assert_eq!(cfg.server.slow_query_log_ms, 1000);
    assert!(
        cfg.database.count_from_status_counters,
        "count_from_status_counters defaults on"
    );

    assert_eq!(cfg.server.max_result_bytes(), Some(64 * 1024 * 1024));
    assert_eq!(cfg.server.max_concurrent_statements(), Some(8));
    assert_eq!(
        cfg.server.slow_query_log_threshold(),
        Some(std::time::Duration::from_millis(1000))
    );
}

#[silo::test]
fn parse_toml_query_guardrails_custom_and_disabled() {
    let toml_str = r#"
[server]
max_result_bytes = 1048576
max_concurrent_statements = 0
slow_query_log_ms = 0

[database]
backend = "fs"
path = "/tmp/silo-%shard%"
count_from_status_counters = false
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");

    assert_eq!(cfg.server.max_result_bytes, 1_048_576);
    assert_eq!(cfg.server.max_result_bytes(), Some(1_048_576));
    assert_eq!(
        cfg.server.max_concurrent_statements(),
        None,
        "0 disables admission control"
    );
    assert_eq!(
        cfg.server.slow_query_log_threshold(),
        None,
        "0 disables slow-query logging"
    );
    assert!(!cfg.database.count_from_status_counters);
}

#[silo::test]
fn parse_toml_with_custom_concurrency_reconcile_interval() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
concurrency_reconcile_interval_ms = 25
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.database.concurrency_reconcile_interval_ms, 25);
}

#[silo::test]
fn parse_toml_grant_scanner_clamps_default() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(
        cfg.database.grant_scanner_batch_size, 256,
        "missing grant_scanner_batch_size should use default"
    );
    assert_eq!(
        cfg.database.grant_scanner_buffer_size, 64,
        "missing grant_scanner_buffer_size should use default"
    );
    assert_eq!(
        cfg.database.grant_scanner_concurrency, 8,
        "missing grant_scanner_concurrency should use default"
    );
}

#[silo::test]
fn parse_toml_with_custom_grant_scanner_clamps() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
grant_scanner_batch_size = 8
grant_scanner_buffer_size = 4
grant_scanner_concurrency = 2
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.database.grant_scanner_batch_size, 8);
    assert_eq!(cfg.database.grant_scanner_buffer_size, 4);
    assert_eq!(cfg.database.grant_scanner_concurrency, 2);
}

#[silo::test]
fn parse_toml_counter_reconciliation_seconds_defaults_off() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert!(
        cfg.database.counter_reconciliation_seconds.is_none(),
        "counter reconciliation should be off by default"
    );
}

#[silo::test]
fn parse_toml_counter_reconciliation_seconds_opt_in() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
counter_reconciliation_seconds = 3600
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.database.counter_reconciliation_seconds, Some(3600));
}

/// Guards against the manual `Default` impl on `DatabaseTemplate` drifting away
/// from the serde defaults. If a future field is added with a `#[serde(default)]`
/// but is not mirrored in the `Default` impl (or vice versa), this fails.
#[silo::test]
fn database_template_default_matches_toml_defaults() {
    let from_default = DatabaseTemplate::default();
    let from_toml: AppConfig = toml::from_str(
        r#"
[database]
backend = "memory"
path = "/tmp/silo-%shard%"
"#,
    )
    .expect("parse TOML");
    assert_eq!(
        from_default.apply_wal_on_close,
        from_toml.database.apply_wal_on_close
    );
    assert_eq!(
        from_default.concurrency_reconcile_interval_ms,
        from_toml.database.concurrency_reconcile_interval_ms
    );
    assert_eq!(
        from_default.counter_reconciliation_seconds,
        from_toml.database.counter_reconciliation_seconds
    );
    assert_eq!(
        from_default.grant_scanner_batch_size,
        from_toml.database.grant_scanner_batch_size
    );
    assert_eq!(
        from_default.grant_scanner_buffer_size,
        from_toml.database.grant_scanner_buffer_size
    );
    assert_eq!(
        from_default.grant_scanner_concurrency,
        from_toml.database.grant_scanner_concurrency
    );
    assert!(from_default.wal.is_none() && from_toml.database.wal.is_none());
    assert!(from_default.slatedb.is_none() && from_toml.database.slatedb.is_none());
    assert!(from_default.memory_cache.is_none() && from_toml.database.memory_cache.is_none());
}

/// Parallel drift guard for `DatabaseConfig`. Although it isn't deserialized
/// from TOML on any production path, it derives `Deserialize` and shares the
/// same `#[serde(default = ...)]` free functions as `DatabaseTemplate`, so the
/// invariant is symmetric and worth pinning explicitly.
#[silo::test]
fn database_config_default_matches_toml_defaults() {
    let from_default = DatabaseConfig::default();
    let from_toml: DatabaseConfig = toml::from_str(
        r#"
name = "shard"
backend = "memory"
path = "/tmp/silo-shard"
"#,
    )
    .expect("parse TOML");
    assert_eq!(
        from_default.apply_wal_on_close,
        from_toml.apply_wal_on_close
    );
    assert_eq!(
        from_default.counter_reconciliation_seconds,
        from_toml.counter_reconciliation_seconds
    );
    assert_eq!(
        from_default.grant_scanner_batch_size,
        from_toml.grant_scanner_batch_size
    );
    assert_eq!(
        from_default.grant_scanner_buffer_size,
        from_toml.grant_scanner_buffer_size
    );
    assert_eq!(
        from_default.grant_scanner_concurrency,
        from_toml.grant_scanner_concurrency
    );
    assert!(from_default.wal.is_none() && from_toml.wal.is_none());
    assert!(from_default.slatedb.is_none() && from_toml.slatedb.is_none());
    assert!(from_default.memory_cache.is_none() && from_toml.memory_cache.is_none());
}

#[silo::test]
fn parse_toml_grant_scanner_request_floor_settings() {
    let toml_str = r#"
[coordination]
backend = "none"

[database]
backend = "memory"
path = "/tmp/silo-%shard%"
grant_scanner_request_floor = false
grant_scanner_request_floor_min_lag_ms = 72057594037927936
grant_scanner_request_noted_max_keys = 16
grant_scanner_request_floor_rebuild_interval_ms = 0
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert!(!cfg.database.grant_scanner_request_floor);
    assert_eq!(
        cfg.database.grant_scanner_request_floor_min_lag_ms,
        silo::request_floor::OTHER_BAND_LAG_MS
    );
    assert_eq!(cfg.database.grant_scanner_request_noted_max_keys, 16);
    assert_eq!(
        cfg.database.grant_scanner_request_floor_rebuild_interval_ms,
        0
    );

    let defaults = DatabaseConfig::default();
    assert!(defaults.grant_scanner_request_floor);
    assert_eq!(defaults.grant_scanner_request_floor_min_lag_ms, 1_000);
    assert_eq!(defaults.grant_scanner_request_noted_max_keys, 4_096);
    assert_eq!(
        defaults.grant_scanner_request_floor_rebuild_interval_ms,
        60_000
    );
}

#[silo::test]
fn parse_toml_server_statement_timeout_uses_default() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.server.statement_timeout_ms, Some(5_000));
    assert_eq!(
        cfg.server.statement_timeout(),
        Some(Duration::from_millis(5_000))
    );
}

#[silo::test]
fn parse_toml_server_statement_timeout_override() {
    let toml_str = r#"
[server]
statement_timeout_ms = 250

[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.server.statement_timeout_ms, Some(250));
    assert_eq!(
        cfg.server.statement_timeout(),
        Some(Duration::from_millis(250))
    );
}

#[silo::test]
fn parse_toml_server_statement_timeout_can_be_disabled_with_zero() {
    let toml_str = r#"
[server]
statement_timeout_ms = 0

[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    assert_eq!(cfg.server.statement_timeout_ms, Some(0));
    assert_eq!(cfg.server.statement_timeout(), None);
}

#[silo::test]
fn parse_toml_with_partial_slatedb_settings_merges_with_defaults() {
    // Regression test: when only some slatedb settings are specified,
    // unspecified fields should use slatedb defaults instead of failing.
    // This matches the behavior users expect from slatedb's own config loaders.
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.slatedb]
# Only specify flush_interval - other fields should use defaults
flush_interval = "1ms"

[database.slatedb.object_store_cache_options]
# Only specify cache options we care about
root_folder = "/var/cache"
cache_puts = true
"#;

    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML with partial slatedb config");

    let slatedb_settings = cfg
        .database
        .slatedb
        .expect("slatedb settings should be present");

    // Verify user-specified values are used
    assert_eq!(
        slatedb_settings.flush_interval,
        Some(std::time::Duration::from_millis(1)),
        "flush_interval should use user-specified value"
    );
    assert_eq!(
        slatedb_settings
            .object_store_cache_options
            .root_folder
            .as_ref()
            .map(|p| p.to_string_lossy().to_string()),
        Some("/var/cache".to_string()),
        "root_folder should use user-specified value"
    );
    assert!(
        slatedb_settings.object_store_cache_options.cache_puts,
        "cache_puts should use user-specified value"
    );

    // Verify unspecified fields use slatedb defaults
    let defaults = slatedb::config::Settings::default();
    assert_eq!(
        slatedb_settings.manifest_poll_interval, defaults.manifest_poll_interval,
        "manifest_poll_interval should use default"
    );
    assert_eq!(
        slatedb_settings.l0_sst_size_bytes, defaults.l0_sst_size_bytes,
        "l0_sst_size_bytes should use default"
    );
    assert_eq!(
        slatedb_settings.l0_max_ssts, defaults.l0_max_ssts,
        "l0_max_ssts should use default"
    );
    assert_eq!(
        slatedb_settings.object_store_cache_options.part_size_bytes,
        defaults.object_store_cache_options.part_size_bytes,
        "part_size_bytes should use default"
    );

    // Silo default: embedded compactor is off unless the user explicitly configures it.
    assert!(
        slatedb_settings.compactor_options.is_none(),
        "compactor_options should default to None when user omits [compactor_options]"
    );
}

#[silo::test]
fn parse_toml_slatedb_compactor_disabled_when_omitted() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.slatedb]
flush_interval = "1ms"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let slatedb_settings = cfg.database.slatedb.expect("slatedb settings present");
    assert!(
        slatedb_settings.compactor_options.is_none(),
        "omitting [compactor_options] must disable the embedded compactor"
    );
}

#[silo::test]
fn parse_toml_slatedb_compactor_enabled_via_nested_scheduler_options() {
    // Regression: the common "only override scheduler_options" shape must still
    // enable the compactor and fill in the rest of CompactorOptions from defaults.
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.slatedb.compactor_options.scheduler_options]
min_compaction_sources = "2"
max_compaction_sources = "16"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let slatedb_settings = cfg.database.slatedb.expect("slatedb settings present");
    let compactor = slatedb_settings
        .compactor_options
        .expect("compactor_options should be Some when [compactor_options.*] is present");
    assert_eq!(
        compactor.scheduler_options.get("min_compaction_sources"),
        Some(&"2".to_string())
    );
    assert_eq!(
        compactor.scheduler_options.get("max_compaction_sources"),
        Some(&"16".to_string())
    );
    let defaults = slatedb::config::CompactorOptions::default();
    assert_eq!(compactor.poll_interval, defaults.poll_interval);
    assert_eq!(
        compactor.max_concurrent_compactions,
        defaults.max_concurrent_compactions
    );
}

#[silo::test]
fn parse_toml_slatedb_compactor_enabled_when_section_present() {
    // When the user explicitly provides [compactor_options], the compactor is enabled and
    // partial overrides merge onto CompactorOptions::default().
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.slatedb.compactor_options]
poll_interval = "7s"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let slatedb_settings = cfg.database.slatedb.expect("slatedb settings present");
    let compactor = slatedb_settings
        .compactor_options
        .expect("compactor_options should be Some when [compactor_options] is present");
    assert_eq!(compactor.poll_interval, std::time::Duration::from_secs(7));
    let defaults = slatedb::config::CompactorOptions::default();
    assert_eq!(
        compactor.max_concurrent_compactions, defaults.max_concurrent_compactions,
        "unspecified compactor fields should use CompactorOptions defaults"
    );
}

#[silo::test]
async fn factory_passes_slatedb_settings_to_shards() {
    // Test that ShardFactory passes slatedb settings from template to opened shards
    let tmp = tempfile::tempdir().unwrap();

    let template = DatabaseTemplate {
        backend: Backend::Fs,
        path: tmp.path().join("%shard%").to_string_lossy().to_string(),
        slatedb: Some(slatedb::config::Settings {
            flush_interval: Some(std::time::Duration::from_millis(25)),
            l0_sst_size_bytes: 16777216, // 16MB
            ..Default::default()
        }),
        ..Default::default()
    };

    let rate_limiter = MockGubernatorClient::new_arc();
    let factory = ShardFactory::new(template, rate_limiter, None);

    let shard_map = ShardMap::create_initial(1).expect("create shard map");
    let shard_id = shard_map.shards()[0].id;
    let shard = factory
        .open(&shard_id, &ShardRange::full())
        .await
        .expect("open shard");

    // Verify the shard works with the custom settings
    shard.db().put(b"key", b"value").await.expect("put");
    shard.db().flush().await.expect("flush");
    let result = shard.db().get(b"key").await.expect("get");
    assert_eq!(result.unwrap().as_ref(), b"value");
}

/// The orphan holder sweep settings default to the documented production
/// values and accept explicit TOML values on the database template.
#[silo::test]
fn parse_toml_orphan_holder_sweep_settings() {
    let defaults: AppConfig = toml::from_str(
        r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#,
    )
    .expect("parse TOML");
    assert_eq!(
        defaults.database.orphan_holder_sweep_slice,
        silo::settings::DEFAULT_ORPHAN_HOLDER_SWEEP_SLICE
    );
    assert_eq!(defaults.database.orphan_holder_grace_ms, 60_000);
    assert_eq!(defaults.database.orphan_holder_stale_ms, 86_400_000);
    assert_eq!(
        DatabaseConfig::default().orphan_holder_stale_ms,
        defaults.database.orphan_holder_stale_ms
    );

    let explicit: AppConfig = toml::from_str(
        r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
orphan_holder_sweep_slice = 250
orphan_holder_grace_ms = 5000
orphan_holder_stale_ms = 0
"#,
    )
    .expect("parse TOML");
    assert_eq!(explicit.database.orphan_holder_sweep_slice, 250);
    assert_eq!(explicit.database.orphan_holder_grace_ms, 5_000);
    assert_eq!(explicit.database.orphan_holder_stale_ms, 0);
}

#[silo::test]
fn parse_toml_drain_rows_defaults_off() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let drain_rows = &cfg.database.drain_rows;
    assert!(!drain_rows.write, "drain rows are not written by default");
    assert!(!drain_rows.read, "drain rows are not read by default");
    assert!(!drain_rows.writes());
    assert_eq!(drain_rows.batch_size, 256);
    assert_eq!(drain_rows.pause_ms, 10);
}

#[silo::test]
fn parse_toml_drain_rows_read_implies_write() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.drain_rows]
read = true
pause_ms = 0
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let drain_rows = &cfg.database.drain_rows;
    assert!(drain_rows.read);
    assert!(!drain_rows.write);
    assert!(
        drain_rows.writes(),
        "an owner that reads drain rows writes them"
    );
    assert_eq!(drain_rows.pause_ms, 0);
    assert_eq!(
        drain_rows.batch_size, 256,
        "unspecified fields keep their defaults"
    );
}

#[silo::test]
fn parse_toml_enqueue_time_index_backfill_defaults_off() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let backfill = &cfg.database.enqueue_time_index_backfill;
    assert!(!backfill.enabled, "the backfill sweep is off by default");
    assert_eq!(backfill.batch_size, 256);
    assert_eq!(backfill.pause_ms, 10);
}

#[silo::test]
fn parse_toml_enqueue_time_index_backfill_opt_in() {
    let toml_str = r#"
[database]
backend = "fs"
path = "/tmp/silo-%shard%"

[database.enqueue_time_index_backfill]
enabled = true
batch_size = 64
"#;
    let cfg: AppConfig = toml::from_str(toml_str).expect("parse TOML");
    let backfill = &cfg.database.enqueue_time_index_backfill;
    assert!(backfill.enabled);
    assert_eq!(backfill.batch_size, 64);
    assert_eq!(
        backfill.pause_ms, 10,
        "unspecified fields keep their defaults"
    );
}
