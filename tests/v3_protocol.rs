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
    let closed = exchange(serde_json::json!({"type":"close","spi_version":3}));
    assert_eq!(closed["type"], "closed");
    drop(input);
    assert!(child.wait().unwrap().success());
    std::fs::remove_file(path).unwrap();
}
