//! Client settings taken from the environment survive our own. Its own test
//! binary, because environment variables are process-wide.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use object_store::ObjectStoreExt as _;
use parqtel_core::config::ObjectStoreConfig;
use parqtel_core::storage::block_store::client;
use std::io::{Read as _, Write as _};

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_http_endpoint_from_the_environment_still_works() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let _ = stream.read(&mut [0u8; 4096]);
            let _ = stream.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    std::env::set_var("AWS_ENDPOINT", endpoint);
    std::env::set_var("AWS_ALLOW_HTTP", "true");
    let store = client(&ObjectStoreConfig {
        enabled: true,
        bucket: "b".into(),
        access_key: Some("a".into()),
        secret_key: Some("s".into()),
        max_retries: 0,
        ..Default::default()
    })
    .unwrap();
    let got = store.get(&object_store::path::Path::from("k")).await;
    assert!(
        matches!(got, Err(object_store::Error::NotFound { .. })),
        "{got:?}"
    );
}
