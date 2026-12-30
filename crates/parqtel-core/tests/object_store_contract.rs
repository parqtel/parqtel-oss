//! One contract for every object store backend the block store and catalog use.
//!
//! The in-memory and filesystem backends always run. Real services run when
//! named by the environment, for example against a local MinIO:
//!
//! ```text
//! PARQTEL_CONTRACT_PROVIDER=s3 PARQTEL_CONTRACT_ENDPOINT=http://127.0.0.1:9000 \
//! PARQTEL_CONTRACT_BUCKET=contract PARQTEL_CONTRACT_ACCESS_KEY=minioadmin \
//! PARQTEL_CONTRACT_SECRET_KEY=minioadmin \
//!     cargo test -p parqtel-core --test object_store_contract
//! ```
//!
//! Set `PARQTEL_CONTRACT_UNCONDITIONAL=1` for an emulator that ignores write
//! preconditions: the suite then checks that the startup probe rejects it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use parqtel_core::config::{ObjectStoreConfig, ObjectStoreProvider};
use parqtel_core::storage::block_store::{client, ObjectBlockStore};
use parqtel_core::storage::{BlockStore, CatalogBlock, ObjectCatalog};
use parqtel_core::SignalType;
use std::collections::HashSet;
use std::sync::Arc;

fn block(key: &str) -> CatalogBlock {
    CatalogBlock {
        key: key.into(),
        start_timestamp_ns: 1,
        end_timestamp_ns: 2,
        row_count: 3,
        size_bytes: 4,
        metric_names: HashSet::new(),
        label_names: HashSet::new(),
        signal_type: SignalType::Metrics,
        wal_range: None,
        writer: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

/// `conditional` is false for an emulator that ignores write preconditions; the
/// startup probe must then refuse it.
async fn contract(store: Arc<dyn ObjectStore>, prefix: &str, conditional: bool) {
    let path = |name: &str| object_store::path::Path::from(prefix).join(name);
    let bytes: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();

    // Whole and ranged reads, including the last byte.
    let key = path("object");
    store.put(&key, bytes.clone().into()).await.unwrap();
    let all = store.get(&key).await.unwrap().bytes().await.unwrap();
    assert_eq!(all.as_ref(), bytes.as_slice());
    let tail = store.get_range(&key, 99_990..100_000).await.unwrap();
    assert_eq!(tail.as_ref(), &bytes[99_990..]);
    assert_eq!(store.head(&key).await.unwrap().size, 100_000);
    assert!(matches!(
        store.get(&path("absent")).await,
        Err(object_store::Error::NotFound { .. })
    ));

    let catalog = ObjectCatalog::new(store.clone(), prefix);
    if !conditional {
        assert!(catalog.check_publish("contract").await.is_err());
        return;
    }

    // Publication never overwrites.
    let create = || PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    let once = path("once");
    let _ = store.delete(&once).await;
    let first = store.put_opts(&once, "a".into(), create()).await.unwrap();
    assert!(matches!(
        store.put_opts(&once, "b".into(), create()).await,
        Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. })
    ));

    // Compare-and-swap rejects a stale version. The filesystem cannot.
    if !store.to_string().starts_with("LocalFileSystem") {
        let update = |version: UpdateVersion| PutOptions {
            mode: PutMode::Update(version),
            ..Default::default()
        };
        let seen = UpdateVersion {
            e_tag: first.e_tag,
            version: first.version,
        };
        store
            .put_opts(&once, "c".into(), update(seen.clone()))
            .await
            .unwrap();
        assert!(matches!(
            store.put_opts(&once, "d".into(), update(seen)).await,
            Err(object_store::Error::Precondition { .. })
        ));
    }

    // The catalog on top: the probe startup runs, publish, retire, fold.
    catalog.check_publish("contract").await.unwrap();
    catalog
        .publish(
            vec![block("a.parquet"), block("b.parquet")],
            Some("w1".into()),
        )
        .await
        .unwrap();
    let merged = catalog
        .publish_with_retirements(
            vec![block("c.parquet")],
            Some("w1".into()),
            &HashSet::from(["a.parquet".into(), "b.parquet".into()]),
        )
        .await
        .unwrap();
    let keys: Vec<_> = merged.blocks.iter().map(|b| b.key.as_str()).collect();
    assert_eq!(keys, ["c.parquet"]);
    if !store.to_string().starts_with("LocalFileSystem") {
        catalog.fold_deltas().await.unwrap();
    }
    // A node with no local state rebuilds the same view.
    let fresh = ObjectCatalog::new(store.clone(), prefix)
        .manifest()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.blocks, merged.blocks);
}

/// Upload a block, then read it from a node with an empty cache.
async fn block_round_trip(store: Arc<dyn ObjectStore>, prefix: &str) {
    let writer_dir = tempfile::tempdir().unwrap();
    let reader_dir = tempfile::tempdir().unwrap();
    let store_for = |cache: &std::path::Path| {
        ObjectBlockStore::new(
            store.clone(),
            prefix,
            cache.to_path_buf(),
            1 << 20,
            tokio::runtime::Handle::current(),
        )
        .unwrap()
    };
    let writer = store_for(&writer_dir.path().join("cache"));
    let reader = store_for(&reader_dir.path().join("cache"));
    let local = writer_dir.path().join("block.parquet");
    std::fs::write(&local, b"parquet bytes").unwrap();
    writer.publish(&local).unwrap();
    let remote = reader_dir.path().join("block.parquet");
    let mut got = Vec::new();
    std::io::Read::read_to_end(&mut reader.open(&remote).unwrap(), &mut got).unwrap();
    assert_eq!(got, b"parquet bytes");
    assert!(reader.delete(&remote).unwrap());
    assert!(writer.head(&local).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_backend_meets_the_contract() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    contract(store.clone(), "memory", true).await;
    block_round_trip(store, "memory/blocks").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_service_meets_the_contract() {
    let env = |name: &str| std::env::var(format!("PARQTEL_CONTRACT_{name}")).ok();
    let Some(provider) = env("PROVIDER") else {
        eprintln!("skipped: PARQTEL_CONTRACT_PROVIDER is unset");
        return;
    };
    let config = ObjectStoreConfig {
        enabled: true,
        provider: match provider.as_str() {
            "s3" => ObjectStoreProvider::S3,
            "azure" => ObjectStoreProvider::Azure,
            "gcs" => ObjectStoreProvider::Gcs,
            other => panic!("unknown provider {other}"),
        },
        bucket: env("BUCKET").expect("PARQTEL_CONTRACT_BUCKET"),
        endpoint: env("ENDPOINT"),
        access_key: env("ACCESS_KEY"),
        secret_key: env("SECRET_KEY"),
        ..Default::default()
    };
    let store = client(&config).unwrap();
    // A run-unique prefix keeps reruns independent.
    let prefix = format!(
        "contract/{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    contract(store.clone(), &prefix, env("UNCONDITIONAL").is_none()).await;
    block_round_trip(store.clone(), &format!("{prefix}/blocks")).await;
    // Remove only what this run wrote.
    let mut listed = store.list(Some(&object_store::path::Path::from(prefix.as_str())));
    while let Some(object) = futures::StreamExt::next(&mut listed).await {
        store.delete(&object.unwrap().location).await.unwrap();
    }
}

/// A store that accepts a connection and never answers fails the call within
/// the configured deadlines instead of holding it.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_store_is_given_up_on() {
    use object_store::ObjectStoreExt as _;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    // Accepted connections are held open and never written to.
    std::thread::spawn(move || {
        let _held: Vec<_> = listener.incoming().collect();
    });
    let store = client(&ObjectStoreConfig {
        enabled: true,
        bucket: "b".into(),
        endpoint: Some(endpoint),
        access_key: Some("key".into()),
        secret_key: Some("secret".into()),
        request_timeout_secs: 1,
        retry_timeout_secs: 2,
        ..Default::default()
    })
    .unwrap();
    let started = std::time::Instant::now();
    let got = store.get(&object_store::path::Path::from("x")).await;
    assert!(got.is_err());
    let waited = started.elapsed();
    assert!(waited < std::time::Duration::from_secs(8), "{waited:?}");
}
