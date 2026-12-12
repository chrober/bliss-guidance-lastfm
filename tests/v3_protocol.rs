use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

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
