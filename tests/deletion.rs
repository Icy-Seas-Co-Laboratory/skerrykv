use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use bytes::Bytes;
use skerrykv::{
    config::Config,
    coordinator::Coordinator,
    engine::{self, Store},
    mcp::Credentials,
    server::{self, BATCH_MEDIA_TYPE, Frame, REQUEST_DELETE, RESULT_DELETE, encode_frame},
};
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn parse_frames(mut data: &[u8]) -> Vec<Frame> {
    let mut frames = Vec::new();
    while !data.is_empty() {
        let len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        assert!(len >= server::FRAME_HEADER_LEN && data.len() >= len + 4);
        assert_eq!(&data[4..8], b"SKB1");
        frames.push(Frame {
            kind: data[8],
            status: data[9],
            ordinal: u64::from_le_bytes(data[12..20].try_into().unwrap()),
            hash: data[20..52].try_into().unwrap(),
            payload: Bytes::copy_from_slice(&data[60..4 + len]),
        });
        data = &data[4 + len..];
    }
    frames
}

fn batch_delete_request(input: Vec<u8>) -> Request<Body> {
    Request::post("/v1/objects/batch-delete")
        .header(header::CONTENT_TYPE, BATCH_MEDIA_TYPE)
        .body(Body::from(input))
        .unwrap()
}

fn authorized_batch_delete_request(input: Vec<u8>) -> Request<Body> {
    let mut request = batch_delete_request(input);
    request.headers_mut().insert(
        header::AUTHORIZATION,
        "Bearer administrator".parse().unwrap(),
    );
    request
}

fn delete_frame(ordinal: u64, hash: [u8; 32]) -> Bytes {
    encode_frame(&Frame {
        kind: REQUEST_DELETE,
        status: 0,
        ordinal,
        hash,
        payload: Bytes::new(),
    })
}

fn config(dir: &TempDir) -> Config {
    let mut c = Config::default();
    c.storage.root = dir.path().join("store");
    c.resources.max_object_mib = 1;
    c.segments.max_size_bytes = 1024 * 1024 + 1024;
    c
}

fn snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, result: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, result);
            } else if path.file_name().unwrap() != "store.lock" {
                result.insert(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    visit(root, root, &mut result);
    result
}

#[test]
fn deletion_survives_restart_and_rebuild_and_reput_restores_object() {
    let dir = TempDir::new().unwrap();
    let c = config(&dir);
    let payload = Bytes::from_static(b"deleted then restored");
    let store = Store::open(&c).unwrap();
    let hash = store.put_many(std::slice::from_ref(&payload)).unwrap()[0].hash;
    store.seal().unwrap();
    let deleted = store.delete(&hash).unwrap();
    assert_eq!(deleted.hash, hash);
    assert!(deleted.deleted);
    assert!(!store.delete(&hash).unwrap().deleted);
    assert!(store.get(&hash).unwrap().is_none());
    drop(store);
    let store = Store::open(&c).unwrap();
    assert!(!store.exists(&hash).unwrap());
    drop(store);
    engine::rebuild(&c, false).unwrap();
    let store = Store::open(&c).unwrap();
    assert!(store.get(&hash).unwrap().is_none());
    let restored = store
        .put_many(std::slice::from_ref(&payload))
        .unwrap()
        .remove(0);
    assert_eq!(restored.hash, hash);
    assert!(!restored.duplicate);
    store.seal().unwrap();
    drop(store);
    engine::rebuild(&c, false).unwrap();
    let store = Store::open(&c).unwrap();
    assert_eq!(store.get(&hash).unwrap().unwrap(), payload);
}

#[test]
fn import_does_not_resurrect_destination_tombstone() {
    let src_dir = TempDir::new().unwrap();
    let dst_dir = TempDir::new().unwrap();
    let src = config(&src_dir);
    let dst = config(&dst_dir);
    let payload = Bytes::from_static(b"imported but deleted");
    let source = Store::open(&src).unwrap();
    let hash = source.put_many(std::slice::from_ref(&payload)).unwrap()[0].hash;
    let live = source
        .put_many(&[Bytes::from_static(b"new import")])
        .unwrap()[0]
        .hash;
    source.seal().unwrap();
    drop(source);
    let dest = Store::open(&dst).unwrap();
    dest.put_many(&[payload]).unwrap();
    assert!(dest.delete(&hash).unwrap().deleted);
    drop(dest);
    engine::import(&dst, &src.storage.root).unwrap();
    let dest = Store::open(&dst).unwrap();
    assert!(dest.get(&hash).unwrap().is_none());
    assert_eq!(dest.get(&live).unwrap().unwrap(), b"new import");
}

#[test]
fn vacuum_dry_run_preserves_files_and_vacuum_preserves_live_and_empty_objects() {
    let dir = TempDir::new().unwrap();
    let c = config(&dir);
    let store = Store::open(&c).unwrap();
    let results = store
        .put_many(&[
            Bytes::new(),
            Bytes::from_static(b"live"),
            Bytes::from_static(b"deleted"),
        ])
        .unwrap();
    store.seal().unwrap();
    assert!(store.delete(&results[2].hash).unwrap().deleted);
    drop(store);
    let before = snapshot(&c.storage.root);
    Store::vacuum(&c, true).unwrap();
    assert_eq!(snapshot(&c.storage.root), before);
    Store::vacuum(&c, false).unwrap();
    let store = Store::open(&c).unwrap();
    assert_eq!(store.get(&results[0].hash).unwrap().unwrap(), b"");
    assert_eq!(store.get(&results[1].hash).unwrap().unwrap(), b"live");
    assert!(store.get(&results[2].hash).unwrap().is_none());
    store.collect_garbage(true).unwrap();
    assert_eq!(store.get(&results[0].hash).unwrap().unwrap(), b"");
    assert_eq!(store.get(&results[1].hash).unwrap().unwrap(), b"live");
    assert!(store.get(&results[2].hash).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cached_delete_is_visible_to_get_and_head_and_reput() {
    let dir = TempDir::new().unwrap();
    let mut c = config(&dir);
    c.cache.payload_mib = 1;
    let coordinator = Coordinator::open(c).await.unwrap();
    let app = server::router(coordinator.clone(), CancellationToken::new()).unwrap();
    let payload = Bytes::from_static(b"cache deletion");
    let hash = coordinator.put(payload.clone()).await.unwrap().hash;
    assert_eq!(coordinator.get(hash).await.unwrap().unwrap(), payload);
    assert_eq!(coordinator.get(hash).await.unwrap().unwrap(), payload);
    assert!(coordinator.delete(hash).await.unwrap().deleted);
    assert!(!coordinator.delete(hash).await.unwrap().deleted);
    let uri = format!("/v1/objects/{}", hex::encode(hash));
    for request in [Request::get(&uri), Request::head(&uri)] {
        let response = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    let restored = coordinator.put(payload.clone()).await.unwrap();
    assert_eq!(restored.hash, hash);
    assert_eq!(coordinator.get(hash).await.unwrap().unwrap(), payload);
    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn batch_delete_requires_administrator_credential() {
    let dir = TempDir::new().unwrap();
    let c = config(&dir);
    let coordinator = Coordinator::open(c).await.unwrap();
    let object = coordinator
        .put(Bytes::from_static(b"protected batch delete"))
        .await
        .unwrap();
    let app = server::router_with_mcp_credentials(
        coordinator.clone(),
        CancellationToken::new(),
        Credentials {
            service: Some("administrator".into()),
            read: Some("reader".into()),
            write: Some("writer".into()),
            maintenance: Some("maintainer".into()),
            gateway: None,
        },
    )
    .unwrap();

    for token in [None, Some("reader"), Some("writer"), Some("maintainer")] {
        let mut request = batch_delete_request(delete_frame(7, object.hash).to_vec());
        if let Some(token) = token {
            request.headers_mut().insert(
                header::AUTHORIZATION,
                format!("Bearer {token}").parse().unwrap(),
            );
        }
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert!(coordinator.exists(object.hash).await.unwrap());
    }

    let response = app
        .oneshot({
            let mut request = batch_delete_request(delete_frame(7, object.hash).to_vec());
            request.headers_mut().insert(
                header::AUTHORIZATION,
                "Bearer administrator".parse().unwrap(),
            );
            request
        })
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let frames = parse_frames(&to_bytes(response.into_body(), 4096).await.unwrap());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].kind, RESULT_DELETE);
    assert_eq!(frames[0].status, 0);
    assert_eq!(frames[0].ordinal, 7);
    assert_eq!(frames[0].hash, object.hash);
    assert!(!coordinator.exists(object.hash).await.unwrap());
    coordinator.shutdown().await.unwrap();
}

#[tokio::test]
async fn batch_delete_is_ordered_idempotent_and_durable_across_restart() {
    let dir = TempDir::new().unwrap();
    let c = config(&dir);
    let coordinator = Coordinator::open(c.clone()).await.unwrap();
    let first = coordinator
        .put(Bytes::from_static(b"first batch object"))
        .await
        .unwrap()
        .hash;
    let second = coordinator
        .put(Bytes::from_static(b"second batch object"))
        .await
        .unwrap()
        .hash;
    let absent = *blake3::hash(b"not stored").as_bytes();
    let app = server::router_with_mcp_credentials(
        coordinator.clone(),
        CancellationToken::new(),
        Credentials {
            service: Some("administrator".into()),
            ..Credentials::default()
        },
    )
    .unwrap();
    let mut input = Vec::new();
    for (ordinal, hash) in [(41, first), (8, absent), (42, first), (9, second)] {
        input.extend_from_slice(&delete_frame(ordinal, hash));
    }
    let response = app
        .clone()
        .oneshot(authorized_batch_delete_request(input))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let frames = parse_frames(&to_bytes(response.into_body(), 4096).await.unwrap());
    assert_eq!(frames.len(), 4);
    assert_eq!(
        frames.iter().map(|frame| frame.ordinal).collect::<Vec<_>>(),
        vec![41, 8, 42, 9]
    );
    assert_eq!(
        frames.iter().map(|frame| frame.kind).collect::<Vec<_>>(),
        vec![RESULT_DELETE; 4]
    );
    assert_eq!(
        frames.iter().map(|frame| frame.status).collect::<Vec<_>>(),
        vec![0, 1, 1, 0]
    );
    assert_eq!(
        frames.iter().map(|frame| frame.hash).collect::<Vec<_>>(),
        vec![first, absent, first, second]
    );
    assert!(!coordinator.exists(first).await.unwrap());
    assert!(!coordinator.exists(second).await.unwrap());

    drop(app);
    coordinator.shutdown().await.unwrap();
    drop(coordinator);
    let reopened = Coordinator::open(c).await.unwrap();
    assert!(!reopened.exists(first).await.unwrap());
    assert!(!reopened.exists(second).await.unwrap());
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn batch_delete_keeps_accepted_deletions_on_malformed_input_and_item_limit() {
    let dir = TempDir::new().unwrap();
    let mut c = config(&dir);
    c.resources.max_batch_items = 2;
    let coordinator = Coordinator::open(c).await.unwrap();
    let first = coordinator
        .put(Bytes::from_static(b"malformed prefix"))
        .await
        .unwrap()
        .hash;
    let second = coordinator
        .put(Bytes::from_static(b"limit prefix"))
        .await
        .unwrap()
        .hash;
    let third = coordinator
        .put(Bytes::from_static(b"limit suffix"))
        .await
        .unwrap()
        .hash;
    let app = server::router_with_mcp_credentials(
        coordinator.clone(),
        CancellationToken::new(),
        Credentials {
            service: Some("administrator".into()),
            ..Credentials::default()
        },
    )
    .unwrap();

    let mut malformed = delete_frame(1, first).to_vec();
    malformed.extend_from_slice(&encode_frame(&Frame {
        kind: REQUEST_DELETE,
        status: 0,
        ordinal: 2,
        hash: second,
        payload: Bytes::from_static(b"must be empty"),
    }));
    let response = app
        .clone()
        .oneshot(authorized_batch_delete_request(malformed))
        .await
        .unwrap();
    let frames = parse_frames(&to_bytes(response.into_body(), 4096).await.unwrap());
    assert_eq!(frames.len(), 2);
    assert_eq!(
        (frames[0].kind, frames[0].status, frames[0].ordinal),
        (RESULT_DELETE, 0, 1)
    );
    assert_eq!(
        (frames[1].kind, frames[1].status, frames[1].ordinal),
        (255, 3, u64::MAX)
    );
    assert!(!coordinator.exists(first).await.unwrap());
    assert!(coordinator.exists(second).await.unwrap());

    let mut over_limit = Vec::new();
    for (ordinal, hash) in [(3, second), (4, third), (5, second)] {
        over_limit.extend_from_slice(&delete_frame(ordinal, hash));
    }
    let response = app
        .oneshot(authorized_batch_delete_request(over_limit))
        .await
        .unwrap();
    let frames = parse_frames(&to_bytes(response.into_body(), 4096).await.unwrap());
    assert_eq!(frames.len(), 3);
    assert_eq!(
        frames[..2]
            .iter()
            .map(|frame| frame.status)
            .collect::<Vec<_>>(),
        vec![0, 0]
    );
    assert_eq!(
        (frames[2].kind, frames[2].status, frames[2].ordinal),
        (255, 5, u64::MAX)
    );
    assert!(!coordinator.exists(second).await.unwrap());
    assert!(!coordinator.exists(third).await.unwrap());
    coordinator.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn garbage_collection_with_readers_and_writers_preserves_objects() {
    let dir = TempDir::new().unwrap();
    let coordinator = Coordinator::open(config(&dir)).await.unwrap();
    let empty = coordinator.put(Bytes::new()).await.unwrap().hash;
    let payload = Bytes::from_static(b"stable reader");
    let hash = coordinator.put(payload.clone()).await.unwrap().hash;
    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let reader = {
        let c = coordinator.clone();
        let b = barrier.clone();
        let payload = payload.clone();
        tokio::spawn(async move {
            b.wait().await;
            for _ in 0..20 {
                assert_eq!(c.get(hash).await.unwrap().unwrap(), payload);
            }
        })
    };
    let writer = {
        let c = coordinator.clone();
        let b = barrier.clone();
        tokio::spawn(async move {
            b.wait().await;
            let mut items = Vec::new();
            for n in 0..20 {
                let p = Bytes::from(format!("concurrent-{n}"));
                let h = c.put(p.clone()).await.unwrap().hash;
                items.push((h, p));
            }
            items
        })
    };
    let gc = {
        let c = coordinator.clone();
        let b = barrier.clone();
        tokio::spawn(async move {
            b.wait().await;
            c.collect_garbage(true).await.unwrap();
        })
    };
    barrier.wait().await;
    reader.await.unwrap();
    let items = writer.await.unwrap();
    gc.await.unwrap();
    for (h, p) in items {
        assert_eq!(coordinator.get(h).await.unwrap().unwrap(), p);
    }
    assert_eq!(coordinator.get(empty).await.unwrap().unwrap(), Bytes::new());
    coordinator.shutdown().await.unwrap();
}
