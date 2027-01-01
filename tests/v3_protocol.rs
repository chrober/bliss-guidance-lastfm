use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

#[test]
fn jsonl_v3_lastmix_observations_are_persisted_by_background_worker() {
    use bliss_guidance_lastfm::store::{ArtistIdentity, GraphStore};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
    let dir = std::env::temp_dir().join(format!(
        "lastmix-v3-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let artifact = dir.join("evidence.json");
    let graph = dir.join("graph.sqlite");
    let library = dir.join("library.sqlite");
    let db = rusqlite::Connection::open(&library).unwrap();
    db.execute_batch("CREATE TABLE contributors(id INTEGER PRIMARY KEY,name TEXT,musicbrainz_id TEXT); CREATE TABLE tracks(id INTEGER PRIMARY KEY,remote INTEGER); CREATE TABLE contributor_track(contributor INTEGER,track INTEGER); INSERT INTO tracks VALUES(1,0); INSERT INTO contributors VALUES(1,'Seed Artist','seed-mbid'); INSERT INTO contributor_track VALUES(1,1);").unwrap();
    drop(db);
    let bytes = serde_json::to_vec(&serde_json::json!({"schema_version":1,"edges":[],
        "artist_observations":[{"artist":"Seed Artist","artist_mbid":"seed-mbid","similar":[
            {"name":"Related Artist","mbid":"related-mbid","score":"0.75"}]}]}))
    .unwrap();
    std::fs::write(&artifact, &bytes).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-lastfm"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |request: serde_json::Value| -> serde_json::Value {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let describe = exchange(serde_json::json!({"type":"describe", "spi_version":3,
        "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["edge","global"],
        "supported_host_policies":["bounded_influence"], "preparation_capabilities":[]}));
    assert_eq!(describe["type"], "manifest");
    let prepared = exchange(
        serde_json::json!({"type":"prepare", "spi_version":3,"job_id":"lastmix",
        "options":{"acquisition_mode":"artifact", "lastmix_graph_persistence":true, "store_path":graph,
            "library_db_path":library,"storage_scope":"all_returned_artists", "budget_bytes":100000000},
        "artifacts":[{"kind":"resolved-lastfm-evidence-v1", "path":artifact, "sha256":format!("{:x}",Sha256::digest(&bytes))}],
        "resources":[], "anchors":[], "selected_channels":[{"channel":"lastfm_artist","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let limit = Instant::now() + Duration::from_secs(10);
    let found = loop {
        let result = GraphStore::open_at(&graph, 0).ok().and_then(|store| {
            let id = store
                .find_artist(&ArtistIdentity {
                    name: "Seed Artist".into(),
                    mbid: Some("seed-mbid".into()),
                })
                .ok()??;
            if store.statistics().ok()?.library_artists != 1 {
                return None;
            }
            store.artist_observation(id).ok()?
        });
        if result.is_some() || Instant::now() >= limit {
            break result;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    .expect("detached worker must store the artist observation");
    assert_eq!(found.acquisition_source, "lastmix");
    assert_eq!(found.edges.len(), 1);
    assert_eq!(found.edges[0].match_score, Some(0.75));
    assert_eq!(
        exchange(serde_json::json!({"type":"close","spi_version":3}))["type"],
        "closed"
    );
    drop(input);
    assert!(child.wait().unwrap().success());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn jsonl_v3_artifact_session_scores_a_host_admitted_track() {
    let path = std::env::temp_dir().join(format!("lastfm-v3-test-{}.json", std::process::id()));
    let bytes = serde_json::to_vec(&serde_json::json!({"schema_version":1,"edges":[
        {"source":{"kind":"track","id":"anchor"},"resolved_candidate_id":"candidate",
         "raw_score":0.9,"identity_confidence":0.8}
    ]}))
    .unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-lastfm"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |request: serde_json::Value| -> serde_json::Value {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    let premature = exchange(
        serde_json::json!({"type":"score", "spi_version":3,"request_id":"early",
        "context":{"scope":"global","context_track_ids":[]},"candidates":[{"candidate_id":"candidate"}]}),
    );
    assert_eq!(premature["code"], "INVALID_PHASE");
    let manifest = exchange(serde_json::json!({"type":"describe", "spi_version":3,
        "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["edge","global"],
        "supported_host_policies":["bounded_influence"], "preparation_capabilities":[]}));
    assert_eq!(manifest["type"], "manifest", "{manifest}");
    let downgrade = exchange(serde_json::json!({"type":"describe", "spi_version":2}));
    assert_eq!(downgrade["code"], "UNSUPPORTED_SPI_VERSION", "{downgrade}");
    let prepared = exchange(
        serde_json::json!({"type":"prepare", "spi_version":3,"job_id":"test",
        "options":{"acquisition_mode":"artifact"}, "artifacts":[{"kind":"resolved-lastfm-evidence-v1",
        "path":path,"sha256":format!("{:x}",Sha256::digest(&bytes))}], "resources":[],
        "anchors":[{"anchor_id":"anchor","candidate_id":"anchor"}],
        "selected_channels":[{"channel":"lastfm_track","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let invalid_context = exchange(
        serde_json::json!({"type":"score", "spi_version":3,"request_id":"invalid",
        "context":{"scope":"edge","left_anchor_id":"not-prepared","context_track_ids":[]},
        "candidates":[{"candidate_id":"candidate"}]}),
    );
    assert_eq!(invalid_context["code"], "INVALID_CONTEXT");
    let scores = exchange(
        serde_json::json!({"type":"score", "spi_version":3, "request_id":"r1",
        "context":{"scope":"edge","left_anchor_id":"anchor","right_anchor_id":null,"context_track_ids":[]},
        "candidates":[{"candidate_id":"candidate"},{"candidate_id":"other"}]}),
    );
    assert_eq!(scores["type"], "scores", "{scores}");
    assert_eq!(scores["signals"].as_array().unwrap().len(), 1);
    assert_eq!(scores["signals"][0]["candidate_id"], "candidate");
    assert_eq!(scores["signals"][0]["channel"], "lastfm_track");
    assert_eq!(
        scores["signals"][0]["explanations"][0]["message_key"],
        "lastfm.similar_track"
    );
    let closed = exchange(serde_json::json!({"type":"close","spi_version":3}));
    assert_eq!(closed["type"], "closed");
    drop(input);
    assert!(child.wait().unwrap().success());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn jsonl_v3_direct_mode_prepares_and_scores_without_leaking_the_key() {
    use std::io::Read;
    use std::net::TcpListener;
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = server.accept().unwrap();
            let mut input = [0; 4096];
            let size = stream.read(&mut input).unwrap();
            let request = String::from_utf8_lossy(&input[..size]);
            let body = if request.contains("track.getSimilar") {
                r#"{"similartracks":{"track":[{"name":"Related Song","mbid":"recording-2","match":0.9,"artist":{"name":"Related Artist","mbid":"artist-2"}}]}}"#
            } else {
                r#"{"similarartists":{"artist":[{"name":"Related Artist","mbid":"artist-2","match":0.8}]}}"#
            };
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        }
    });
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let store = std::env::temp_dir().join(format!(
        "lastfm-v3-direct-{}-{nonce}.sqlite",
        std::process::id()
    ));
    let mut child = Command::new(env!("CARGO_BIN_EXE_bliss-guidance-lastfm"))
        .env("BLISS_GUIDANCE_LASTFM_API_KEY", "synthetic-test-secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut exchange = |request: serde_json::Value| -> serde_json::Value {
        writeln!(input, "{request}").unwrap();
        input.flush().unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        assert!(!line.contains("synthetic-test-secret"));
        serde_json::from_str(&line).unwrap()
    };
    let manifest = exchange(serde_json::json!({"type":"describe", "spi_version":3,
        "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["edge","global"],
        "supported_host_policies":["bounded_influence"], "preparation_capabilities":[]}));
    assert_eq!(manifest["type"], "manifest");
    let prepared = exchange(
        serde_json::json!({"type":"prepare", "spi_version":3,"job_id":"direct",
        "options":{"acquisition_mode":"direct", "api_endpoint":endpoint, "store_path":store,
            "request_deadline_ms":5000,"max_concurrent_requests":2}, "artifacts":[], "resources":[],
        "anchors":[{"anchor_id":"seed","candidate_id":"seed","title":"Seed Song","artist":"Seed Artist",
            "recording_mbid":"recording-1","artist_mbids":["artist-1"]}],
        "selected_channels":[{"channel":"lastfm_artist","policy":"bounded_influence","weight":0.5}]}),
    );
    assert_eq!(prepared["type"], "prepared", "{prepared}");
    let scores = exchange(
        serde_json::json!({"type":"score", "spi_version":3,"request_id":"r1",
        "context":{"scope":"edge","left_anchor_id":"seed","right_anchor_id":null,"context_track_ids":[]},
        "candidates":[{"candidate_id":"match","artist":"Related Artist","artist_mbids":["artist-2"]}]}),
    );
    assert_eq!(scores["type"], "scores", "{scores}");
    assert_eq!(scores["signals"][0]["channel"], "lastfm_artist", "{scores}");
    assert_eq!(
        scores["signals"][0]["explanations"][0]["message_key"],
        "lastfm.similar_artist"
    );
    assert_eq!(
        exchange(serde_json::json!({"type":"close","spi_version":3}))["type"],
        "closed"
    );
    drop(input);
    assert!(child.wait().unwrap().success());
    worker.join().unwrap();
    let _ = std::fs::remove_file(store);
}
