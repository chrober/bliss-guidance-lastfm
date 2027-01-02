// SPDX-License-Identifier: GPL-3.0-only

use bliss_guidance_lastfm::direct;
use bliss_playlist_guidance_spi::policy::HostPolicyKind;
use bliss_playlist_guidance_spi::{
    encode, ArtifactDescriptor, Candidate, Capability, ChannelDescriptor, Diagnostics,
    GuidanceRequest, GuidanceResponse, GuidanceScope, GuidanceSignal, Manifest, V3GuidanceRequest,
    PROTOCOL_NAME, SPI_VERSION, V3_SPI_VERSION,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{self, BufRead, Write};

const PROVIDER_ID: &str = "lastfm-guidance";
const PROVIDER_VERSION: &str = env!("CARGO_PKG_VERSION");
const PROGRAM: &str = env!("CARGO_PKG_NAME");

fn version_metadata_json() -> String {
    let graph_schema = bliss_guidance_lastfm::store::SCHEMA_VERSION;
    format!(
        "{{\"schema_version\":1,\"program\":\"{PROGRAM}\",\"version\":\"{PROVIDER_VERSION}\",\"provider_id\":\"{PROVIDER_ID}\",\"spi_version\":{V3_SPI_VERSION},\"acquisition_modes\":[\"artifact\",\"direct\"],\"offline_graph_schema_version\":{graph_schema},\"lastmix_artist_persistence\":true,\"lastmix_artist_cache_lookup\":true,\"artist_refresh_targets\":true,\"artist_graph_cleanup\":true,\"graph_commands\":[\"status\",\"sync\",\"compact\",\"delete\"],\"channel_policies\":{{\"lastfm_track\":[\"bounded_influence\"],\"lastfm_artist\":[\"bounded_influence\",\"target_share\"]}}}}"
    )
}

fn usage() -> &'static str {
    "Usage:\n  bliss-guidance-lastfm version [--json]\n  bliss-guidance-lastfm graph <status|sync|compact|delete|read-artists> --request <path>\n  bliss-guidance-lastfm"
}

#[derive(Debug, Deserialize)]
struct SemanticArtifact {
    schema_version: u8,
    edges: Vec<SemanticEdge>,
    #[serde(default)]
    artist_observations: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct SemanticEntity {
    kind: String,
    id: String,
    #[serde(default)]
    mbid: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SemanticEdge {
    source: SemanticEntity,
    #[serde(default)]
    resolved_candidate_id: Option<String>,
    #[serde(default)]
    raw_rank: Option<u32>,
    #[serde(default)]
    raw_score: Option<f64>,
    #[serde(default = "default_confidence")]
    identity_confidence: f64,
    #[serde(default)]
    observed_at: Option<String>,
}

fn default_confidence() -> f64 {
    1.0
}

#[derive(Default)]
struct Provider {
    // Source entity id -> candidate id -> channel -> strongest relation.
    edges: HashMap<String, HashMap<String, BTreeMap<String, EdgeScore>>>,
    // LMS source-track ID -> artist source IDs used by Last.fm artist edges.
    // This bridge is derived from the host-provided SPI anchors at prepare
    // time, preferably via MusicBrainz artist IDs.
    artist_sources_by_track: HashMap<String, Vec<String>>,
    seed_artists_by_anchor: HashMap<String, String>,
    direct: Option<direct::DirectPrepared>,
    snapshot_id: Option<String>,
    prepared: bool,
    diagnostic_level: String,
    pending_persistence: Option<serde_json::Value>,
    lastmix_observations: Vec<serde_json::Value>,
}

#[derive(Clone)]
struct EdgeScore {
    score: f64,
    confidence: f64,
    kind: String,
    observed_at: Option<String>,
}

impl Provider {
    fn manifest() -> Manifest {
        Manifest {
            spi_version: SPI_VERSION,
            provider_id: PROVIDER_ID.to_owned(),
            provider_version: PROVIDER_VERSION.to_owned(),
            protocol: PROTOCOL_NAME.to_owned(),
            capabilities: vec![
                Capability::GlobalCandidateGuidance,
                Capability::EdgeCandidateGuidance,
            ],
            channels: vec![
                ChannelDescriptor {
                    channel: "lastfm_track".to_owned(),
                    scopes: vec![GuidanceScope::Edge, GuidanceScope::Global],
                    supported_host_policies: vec![HostPolicyKind::BoundedInfluence],
                },
                ChannelDescriptor {
                    channel: "lastfm_artist".to_owned(),
                    scopes: vec![GuidanceScope::Edge, GuidanceScope::Global],
                    supported_host_policies: vec![
                        HostPolicyKind::BoundedInfluence,
                        HostPolicyKind::TargetShare,
                    ],
                },
            ],
            required_context: vec!["candidate_identity".to_owned(), "route_context".to_owned()],
            configuration_schema: Some(serde_json::json!({
                "type": "object",
                "properties": {
                    "acquisition_mode": {"enum": ["artifact", "direct"]},
                    "lastmix_graph_persistence": {"type": "boolean"},
                    "store_path": {"type": "string"},
                    "library_db_path": {"type": "string"},
                    "legacy_cache_path": {"type": "string"},
                    "retrieval_policy": {"enum": ["online_with_cache", "offline_preferred", "offline_only"]},
                    "artist_result_limit": {"type": "integer", "minimum": 0},
                    "artist_refresh_days": {"type": "integer", "minimum": 1, "maximum": 4294967295u64},
                    "empty_artist_refresh_days": {"type": "integer", "minimum": 1, "maximum": 4294967295u64},
                    "budget_bytes": {"type": "integer", "minimum": 1},
                    "storage_scope": {"enum": ["all_returned_artists", "local_artists_only"]},
                    "request_deadline_ms": {"type": "integer", "minimum": 100, "maximum": 60000},
                    "max_concurrent_requests": {"type": "integer", "minimum": 1, "maximum": 8},
                    "api_endpoint": {"type": "string"},
                    "lastfm_track_influence": {"type": "integer", "minimum": 0, "maximum": 100},
                    "lastfm_artist_mode": {"enum": ["target_share", "bounded_influence"]},
                    "lastfm_artist_level": {"type": "integer", "minimum": 0, "maximum": 100}
                    ,"include_seed_artist": {"type": "boolean"}
                    ,"diagnostic_level": {"enum": ["warning", "info", "debug"]}
                },
                "additionalProperties": false
            })),
        }
    }

    fn prepare_with_anchors(
        &mut self,
        artifacts: &[ArtifactDescriptor],
        _resources: &[bliss_playlist_guidance_spi::ResourceDescriptor],
        anchors: &[bliss_playlist_guidance_spi::Anchor],
    ) -> Result<(Option<String>, Diagnostics), String> {
        self.direct = None;
        let descriptor = artifacts
            .iter()
            .find(|artifact| artifact.kind == "resolved-lastfm-evidence-v1")
            .ok_or_else(|| "resolved-lastfm-evidence-v1 artifact is required".to_owned())?;
        let bytes = fs::read(&descriptor.path)
            .map_err(|error| format!("cannot read semantic artifact: {error}"))?;
        let actual_sha256 = format!("{:x}", Sha256::digest(&bytes));
        if !actual_sha256.eq_ignore_ascii_case(&descriptor.sha256) {
            return Err("semantic artifact sha256 mismatch".to_owned());
        }
        let artifact: SemanticArtifact = serde_json::from_slice(&bytes)
            .map_err(|error| format!("cannot decode semantic artifact: {error}"))?;
        if artifact.schema_version != 1 {
            return Err("unsupported semantic artifact schema".to_owned());
        }
        self.lastmix_observations = artifact.artist_observations;

        self.edges.clear();
        self.artist_sources_by_track.clear();
        let mut artist_sources_by_mbid = HashMap::<String, BTreeSet<String>>::new();
        let mut artist_sources_by_name = HashMap::<String, BTreeSet<String>>::new();
        for edge in &artifact.edges {
            if edge.source.kind != "artist" {
                continue;
            }
            if let Some(mbid) = edge.source.mbid.as_deref() {
                artist_sources_by_mbid
                    .entry(mbid.to_ascii_lowercase())
                    .or_default()
                    .insert(edge.source.id.clone());
            }
            if let Some(name) = edge.source.name.as_deref() {
                artist_sources_by_name
                    .entry(normalize_artist_name(name))
                    .or_default()
                    .insert(edge.source.id.clone());
            }
        }
        for anchor in anchors {
            let mut artist_sources = BTreeSet::new();
            for mbid in &anchor.track.artist_mbids {
                if let Some(source_ids) = artist_sources_by_mbid.get(&mbid.to_ascii_lowercase()) {
                    artist_sources.extend(source_ids.iter().cloned());
                }
            }
            // MBIDs are the authoritative join. Name matching keeps artist
            // guidance useful for a source whose metadata has no artist MBID.
            if artist_sources.is_empty() {
                if let Some(name) = anchor.track.artist.as_deref() {
                    if let Some(source_ids) =
                        artist_sources_by_name.get(&normalize_artist_name(name))
                    {
                        artist_sources.extend(source_ids.iter().cloned());
                    }
                }
            }
            if !artist_sources.is_empty() {
                self.artist_sources_by_track.insert(
                    anchor.anchor_id.clone(),
                    artist_sources.into_iter().collect(),
                );
            }
        }
        for edge in artifact.edges {
            let channel = match edge.source.kind.as_str() {
                // Better Call Bliss serializes Last.fm track observations as
                // recording entities, matching the shared semantic-evidence
                // vocabulary. Retain `track` for older valid artifacts.
                "recording" | "track" => "lastfm_track",
                "artist" => "lastfm_artist",
                _ => continue,
            };
            let Some(candidate_id) = edge.resolved_candidate_id else {
                // Unresolved provider identities are deliberately ignored. The
                // optimizer must only receive guidance for local candidates.
                continue;
            };
            let score = edge
                .raw_score
                .map(|value| value.clamp(0.0, 1.0))
                .or_else(|| edge.raw_rank.map(|rank| 1.0 / f64::from(rank)))
                .unwrap_or(0.0);
            let by_channel = self
                .edges
                .entry(edge.source.id.clone())
                .or_default()
                .entry(candidate_id)
                .or_default();
            let entry = by_channel
                .entry(channel.to_owned())
                .or_insert_with(|| EdgeScore {
                    score: 0.0,
                    confidence: 0.0,
                    kind: edge.source.kind.clone(),
                    observed_at: edge.observed_at.clone(),
                });
            // Multiple source relationships support the same candidate. Keep
            // the strongest one for deterministic, bounded guidance.
            if score * edge.identity_confidence > entry.score * entry.confidence {
                entry.score = score;
                entry.confidence = edge.identity_confidence.clamp(0.0, 1.0);
                entry.kind = edge.source.kind;
                entry.observed_at = edge.observed_at;
            }
        }

        let snapshot_id = format!("{}:sources:{}", actual_sha256, self.edges.len());
        self.snapshot_id = Some(snapshot_id.clone());
        self.prepared = true;
        Ok((
            Some(snapshot_id),
            Diagnostics {
                state: Some("fresh".to_owned()),
                request_count: 1,
                failure_count: 0,
                details: Some(serde_json::json!({
                    "source_entities": self.edges.len(),
                    "track_artist_mappings": self.artist_sources_by_track.len(),
                    "resolved_candidate_edges": self.edges.values()
                        .map(|by_candidate| by_candidate.values().map(BTreeMap::len).sum::<usize>())
                        .sum::<usize>(),
                    "log_events_v1": if wants_info(&self.diagnostic_level) {
                        vec![provider_log_event(
                            "info", "prepare", "lastfm_prepare_completed", None, None,
                            Some(self.edges.values().map(|by_candidate| by_candidate.values().map(BTreeMap::len).sum::<usize>()).sum::<usize>()),
                            Some(serde_json::json!({
                                "source": "LastMix",
                                "source_entities": self.edges.len(),
                                "track_artist_mappings": self.artist_sources_by_track.len(),
                            })),
                        )]
                    } else { Vec::new() },
                })),
            },
        ))
    }

    fn prepare_direct(
        &mut self,
        options: &serde_json::Value,
        anchors: &[bliss_playlist_guidance_spi::Anchor],
    ) -> Result<(Option<String>, Diagnostics), String> {
        self.edges.clear();
        self.artist_sources_by_track.clear();
        let parsed = direct::DirectOptions::from_prepare_options(options)?;
        self.diagnostic_level = parsed.diagnostic_level.clone();
        let (mut prepared, diagnostics) =
            direct::DirectPrepared::prepare_deferred(&parsed, anchors)?;
        let writes = prepared.take_pending_writes()?;
        self.pending_persistence = if writes.as_array().is_some_and(|items| !items.is_empty()) {
            Some(serde_json::json!({"options": options, "writes": writes}))
        } else {
            None
        };
        let snapshot_id = format!(
            "direct:sources:{}:requests:{}:cache_hits:{}",
            anchors.len(),
            prepared.request_count,
            prepared.cache_hits,
        );
        self.snapshot_id = Some(snapshot_id.clone());
        self.direct = Some(prepared);
        self.prepared = true;
        Ok((Some(snapshot_id), diagnostics))
    }

    fn score(
        &self,
        request_id: &str,
        context: &bliss_playlist_guidance_spi::ScoreContext,
        candidates: &[Candidate],
    ) -> GuidanceResponse {
        if !self.prepared {
            return GuidanceResponse::Error {
                provider_id: Some(PROVIDER_ID.to_owned()),
                code: "NOT_PREPARED".to_owned(),
                message: "provider must receive prepare before score".to_owned(),
                retryable: false,
            };
        }
        let mut source_ids = context.context_track_ids.clone();
        source_ids.extend(
            [
                context.left_anchor_id.as_deref(),
                context.right_anchor_id.as_deref(),
            ]
            .into_iter()
            .flatten()
            .map(str::to_owned),
        );
        let artist_source_ids = source_ids
            .iter()
            .filter_map(|track_id| self.artist_sources_by_track.get(track_id))
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        source_ids.extend(artist_source_ids);
        source_ids.sort_unstable();
        source_ids.dedup();
        let mut signals = Vec::new();
        if let Some(direct) = &self.direct {
            for (candidate_id, channel, score) in direct.signals(context, candidates) {
                signals.push(
                    GuidanceSignal {
                        candidate_id,
                        channel,
                        scope: context.scope.clone(),
                        score,
                        confidence: 1.0,
                        rationale: Some("Last.fm direct similarity".to_owned()),
                        observed_at: None,
                        observation: None,
                    }
                    .bounded(),
                );
            }
        }
        for candidate in candidates {
            let mut best_by_channel: BTreeMap<String, (f64, f64, String, Option<String>)> =
                BTreeMap::new();
            for source_id in &source_ids {
                let Some(by_channel) = self
                    .edges
                    .get(source_id)
                    .and_then(|by_candidate| by_candidate.get(&candidate.candidate_id))
                else {
                    continue;
                };
                for (channel, score) in by_channel {
                    let weighted = score.score * score.confidence;
                    let replace = best_by_channel
                        .get(channel)
                        .map(|entry| weighted > entry.0)
                        .unwrap_or(true);
                    if replace {
                        best_by_channel.insert(
                            channel.clone(),
                            (
                                weighted,
                                score.confidence,
                                score.kind.clone(),
                                score.observed_at.clone(),
                            ),
                        );
                    }
                }
            }
            for (channel, (score, confidence, kind, observed_at)) in best_by_channel {
                signals.push(
                    GuidanceSignal {
                        candidate_id: candidate.candidate_id.clone(),
                        channel,
                        scope: context.scope.clone(),
                        score: score.clamp(0.0, 1.0),
                        confidence: confidence.clamp(0.0, 1.0),
                        rationale: Some(format!("Last.fm similar {kind}")),
                        observed_at,
                        observation: None,
                    }
                    .bounded(),
                );
            }
        }
        // Some hosts explicitly request their established source-artist
        // continuity behavior. This is identity evidence, not an external
        // Last.fm relationship, and is restricted to the active anchors.
        for candidate in candidates {
            let Some(name) = candidate.artist.as_deref().map(normalize_artist_name) else {
                continue;
            };
            if name.is_empty()
                || !source_ids
                    .iter()
                    .any(|id| self.seed_artists_by_anchor.get(id) == Some(&name))
            {
                continue;
            }
            if let Some(signal) = signals.iter_mut().find(|signal| {
                signal.candidate_id == candidate.candidate_id && signal.channel == "lastfm_artist"
            }) {
                if signal.score <= 0.0 {
                    signal.score = 1.0;
                    signal.confidence = 1.0;
                    signal.rationale = Some("source artist identity".to_owned());
                }
            } else {
                signals.push(GuidanceSignal {
                    candidate_id: candidate.candidate_id.clone(),
                    channel: "lastfm_artist".to_owned(),
                    scope: context.scope.clone(),
                    score: 1.0,
                    confidence: 1.0,
                    rationale: Some("source artist identity".to_owned()),
                    observed_at: None,
                    observation: None,
                });
            }
        }
        let matched = signals.len();
        let track_supported = signals
            .iter()
            .filter(|signal| signal.channel == "lastfm_track")
            .count();
        let artist_supported = signals
            .iter()
            .filter(|signal| signal.channel == "lastfm_artist")
            .count();
        let log_events = if self.diagnostic_level == "debug" {
            vec![provider_log_event(
                "debug",
                "score",
                "lastfm_scoring_completed",
                None,
                None,
                Some(matched),
                Some(serde_json::json!({
                    "candidates": candidates.len(),
                    "similar_track_supported": track_supported,
                    "similar_artist_supported": artist_supported,
                })),
            )]
        } else {
            Vec::new()
        };
        GuidanceResponse::Scores {
            provider_id: PROVIDER_ID.to_owned(),
            request_id: request_id.to_owned(),
            signals,
            diagnostics: Diagnostics {
                state: Some("fresh".to_owned()),
                request_count: 1,
                failure_count: 0,
                details: Some(serde_json::json!({
                    "matched_candidates": matched,
                    "log_events_v1": log_events,
                })),
            },
        }
    }
}

fn spawn_background_persistence(pending: &serde_json::Value) -> Result<(), String> {
    let payload = serde_json::to_vec(pending)
        .map_err(|error| format!("cannot encode background refresh: {error}"))?;
    let mut child = std::process::Command::new(std::env::current_exe().map_err(|e| e.to_string())?)
        .arg("persist-guidance-background")
        .env_remove(direct::API_KEY_ENVIRONMENT)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|error| format!("cannot start background refresh: {error}"))?;
    let mut stdin = child
        .stdin
        .take()
        .ok_or("background refresh stdin unavailable")?;
    stdin
        .write_all(&payload)
        .map_err(|error| format!("cannot send background refresh: {error}"))?;
    drop(stdin);
    Ok(())
}

fn run_background_persistence() -> Result<(), String> {
    use fs2::FileExt;
    let payload: serde_json::Value = serde_json::from_reader(io::stdin().lock())
        .map_err(|error| format!("invalid background refresh input: {error}"))?;
    let options = direct::DirectOptions::from_prepare_options(&payload["options"])?;
    let result: Result<(), String> = (|| {
        let lock_path =
            std::path::Path::new(&options.store_path).with_extension("guidance-refresh.lock");
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
            .map_err(|error| format!("cannot open refresh lock: {error}"))?;
        // Wait only in the detached, low-priority worker. Dropping a concurrent
        // refresh would silently lose a different job's missing artist lookups.
        lock.lock_exclusive().map_err(|error| error.to_string())?;
        let reports = direct::persist_pending_writes(&options, payload["writes"].clone())?;
        if payload["options"]["lastmix_graph_persistence"].as_bool() == Some(true) {
            if let Some(library) = options.library_db_path.as_deref() {
                bliss_guidance_lastfm::library_membership::refresh_coalesced(
                    std::path::Path::new(library),
                    std::path::Path::new(&options.store_path),
                )?;
            }
        }
        for (index, report) in reports.iter().enumerate() {
            report_persistence_event(&options.store_path, "info", index, report)?;
        }
        Ok(())
    })();
    if let Err(error) = &result {
        let _ = report_persistence_error(&options.store_path, error);
    }
    result
}

fn run_queued_drain(path: &std::path::Path) -> Result<(), String> {
    let bytes = std::fs::read(path)
        .map_err(|e| format!("cannot read deferred Last.fm drain request: {e}"))?;
    let value: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| format!("invalid deferred Last.fm drain request: {e}"))?;
    let options = direct::DirectOptions::from_prepare_options(&value)?;
    let result = direct::drain_queued_artists(&options);
    match result {
        Ok(reports) => {
            for (index, report) in reports.iter().enumerate() {
                report_persistence_event(&options.store_path, "info", index, report)?;
            }
            Ok(())
        }
        Err(error) => {
            let _ = report_persistence_error(&options.store_path, &error);
            Err(error)
        }
    }
}

fn report_persistence_error(store_path: &str, error: &str) -> Result<(), String> {
    let safe_error: String = error.chars().take(512).collect();
    report_persistence_event(
        store_path,
        "error",
        0,
        &serde_json::json!({"error": safe_error}),
    )
}

fn report_persistence_event(
    store_path: &str,
    level: &str,
    index: usize,
    event: &serde_json::Value,
) -> Result<(), String> {
    let parent = std::path::Path::new(store_path)
        .parent()
        .ok_or("missing graph directory")?;
    let dir = parent.join("persistence-errors");
    std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| error.to_string())?
        .as_nanos();
    let stem = format!("{level}-{}-{}", std::process::id(), stamp + index as u128);
    let temporary = dir.join(format!("{stem}.tmp"));
    let final_path = dir.join(format!("{stem}.json"));
    std::fs::write(
        &temporary,
        serde_json::to_vec(event).map_err(|error| error.to_string())?,
    )
    .map_err(|error| error.to_string())?;
    std::fs::rename(temporary, final_path).map_err(|error| error.to_string())?;
    // Notification is only a wake-up hint; the report remains durable if LMS
    // is offline or the listener is unavailable.
    let endpoint = parent.join("persistence-notify-port");
    if std::fs::metadata(&endpoint).is_ok_and(|m| m.is_file() && m.len() <= 8) {
        if let Ok(port) = std::fs::read_to_string(endpoint) {
            if let Ok(port) = port.trim().parse::<u16>() {
                if port != 0 {
                    if let Ok(socket) = std::net::UdpSocket::bind("127.0.0.1:0") {
                        let _ = socket.send_to(b"wake", (std::net::Ipv4Addr::LOCALHOST, port));
                    }
                }
            }
        }
    }
    Ok(())
}

fn diagnostic_level(options: &serde_json::Value) -> &str {
    options
        .get("diagnostic_level")
        .and_then(serde_json::Value::as_str)
        .filter(|value| matches!(*value, "warning" | "info" | "debug"))
        .unwrap_or("warning")
}

fn wants_info(level: &str) -> bool {
    matches!(level, "info" | "debug")
}

fn provider_log_event(
    level: &str,
    phase: &str,
    event: &str,
    operation: Option<&str>,
    source: Option<serde_json::Value>,
    result_count: Option<usize>,
    details: Option<serde_json::Value>,
) -> serde_json::Value {
    serde_json::json!({
        "event_version": "guidance_log_event_v1",
        "level": level,
        "phase": phase,
        "event": event,
        "provider_id": PROVIDER_ID,
        "operation": operation,
        "source": source,
        "cache_state": null,
        "result_count": result_count,
        "details": details,
    })
}

fn normalize_artist_name(name: &str) -> String {
    name.trim().to_lowercase()
}

fn handle(provider: &mut Provider, request: GuidanceRequest) -> GuidanceResponse {
    match request {
        GuidanceRequest::Describe { spi_version, .. } => {
            if spi_version != SPI_VERSION {
                return GuidanceResponse::Error {
                    provider_id: Some(PROVIDER_ID.to_owned()),
                    code: "UNSUPPORTED_SPI_VERSION".to_owned(),
                    message: format!("provider supports SPI version {SPI_VERSION}"),
                    retryable: false,
                };
            }
            GuidanceResponse::Manifest(Provider::manifest())
        }
        GuidanceRequest::Prepare {
            spi_version,
            options,
            artifacts,
            resources,
            anchors,
            ..
        } => {
            if spi_version != SPI_VERSION {
                return GuidanceResponse::Error {
                    provider_id: Some(PROVIDER_ID.to_owned()),
                    code: "UNSUPPORTED_SPI_VERSION".to_owned(),
                    message: format!("provider supports SPI version {SPI_VERSION}"),
                    retryable: false,
                };
            }
            provider.diagnostic_level = diagnostic_level(&options).to_owned();
            provider.pending_persistence = None;
            provider.lastmix_observations.clear();
            provider.seed_artists_by_anchor.clear();
            if options
                .get("include_seed_artist")
                .and_then(serde_json::Value::as_bool)
                == Some(true)
            {
                provider.seed_artists_by_anchor = anchors
                    .iter()
                    .filter_map(|anchor| {
                        let name = normalize_artist_name(anchor.track.artist.as_deref()?);
                        (!name.is_empty()).then(|| (anchor.anchor_id.clone(), name))
                    })
                    .collect();
            }
            let result = if options
                .get("acquisition_mode")
                .and_then(serde_json::Value::as_str)
                == Some("direct")
            {
                provider.prepare_direct(&options, &anchors)
            } else {
                provider.prepare_with_anchors(&artifacts, &resources, &anchors)
            };
            if result.is_ok()
                && options
                    .get("acquisition_mode")
                    .and_then(serde_json::Value::as_str)
                    == Some("artifact")
                && options
                    .get("lastmix_graph_persistence")
                    .and_then(serde_json::Value::as_bool)
                    == Some(true)
            {
                let mut persistence_options = options.clone();
                if let Some(object) = persistence_options.as_object_mut() {
                    object.insert("acquisition_mode".into(), serde_json::json!("direct"));
                    object.insert("request_deadline_ms".into(), serde_json::json!(100));
                    object.insert("max_concurrent_requests".into(), serde_json::json!(1));
                }
                if let Ok(parsed) =
                    direct::DirectOptions::from_prepare_options(&persistence_options)
                {
                    if let Ok(writes) = direct::lastmix_pending_writes(
                        &provider.lastmix_observations,
                        parsed.artist_result_limit.value(),
                    ) {
                        if writes.as_array().is_some_and(|items| !items.is_empty()) {
                            provider.pending_persistence = Some(
                                serde_json::json!({"options":persistence_options,"writes":writes}),
                            );
                        }
                    }
                }
            }
            match result {
                Ok((snapshot_id, diagnostics)) => GuidanceResponse::Prepared {
                    provider_id: PROVIDER_ID.to_owned(),
                    snapshot_id,
                    diagnostics,
                },
                Err(message) => GuidanceResponse::Error {
                    provider_id: Some(PROVIDER_ID.to_owned()),
                    code: "PREPARE_FAILED".to_owned(),
                    message,
                    retryable: true,
                },
            }
        }
        GuidanceRequest::Score {
            spi_version,
            request_id,
            context,
            candidates,
        } => {
            if spi_version != SPI_VERSION {
                return GuidanceResponse::Error {
                    provider_id: Some(PROVIDER_ID.to_owned()),
                    code: "UNSUPPORTED_SPI_VERSION".to_owned(),
                    message: format!("provider supports SPI version {SPI_VERSION}"),
                    retryable: false,
                };
            }
            provider.score(&request_id, &context, &candidates)
        }
        GuidanceRequest::Close { .. } => GuidanceResponse::Closed {
            provider_id: PROVIDER_ID.to_owned(),
        },
    }
}

fn manifest_v3() -> serde_json::Value {
    let mut manifest = serde_json::to_value(Provider::manifest()).expect("manifest serializes");
    manifest["type"] = serde_json::json!("manifest");
    manifest["spi_version"] = serde_json::json!(V3_SPI_VERSION);
    manifest["protocol"] = serde_json::json!(bliss_playlist_guidance_spi::V3_PROTOCOL_NAME);
    manifest
}

#[derive(Default)]
struct V3Session {
    provider: Provider,
    describe: Option<V3GuidanceRequest>,
    prepare: Option<V3GuidanceRequest>,
}

fn v3_error(code: &str, message: impl Into<String>) -> serde_json::Value {
    serde_json::json!({"type":"error", "provider_id":PROVIDER_ID, "code":code,
        "message":message.into(), "retryable":false})
}

fn handle_v3(session: &mut V3Session, request: V3GuidanceRequest) -> serde_json::Value {
    match &request {
        V3GuidanceRequest::Describe { .. } if session.describe.is_none() => {
            session.describe = Some(request);
            manifest_v3()
        }
        V3GuidanceRequest::Prepare {
            options,
            artifacts,
            resources,
            anchors,
            selected_channels,
            ..
        } if session.describe.is_some() && session.prepare.is_none() => {
            let manifest = match bliss_playlist_guidance_spi::decode_v3_manifest(
                &manifest_v3().to_string(),
                PROVIDER_ID,
            ) {
                Ok(manifest) => manifest,
                Err(error) => return v3_error("INVALID_MANIFEST", error.to_string()),
            };
            let mut active = BTreeSet::new();
            for scope in [GuidanceScope::Global, GuidanceScope::Edge] {
                let report = match bliss_playlist_guidance_spi::negotiate_v3_report(
                    PROVIDER_ID,
                    session.describe.as_ref().unwrap(),
                    &manifest,
                    &request,
                    scope,
                ) {
                    Ok(report) => report,
                    Err(error) => return v3_error("NEGOTIATION_FAILED", error),
                };
                for (channel, diagnostic) in report.channels {
                    if diagnostic.status
                        == bliss_playlist_guidance_spi::negotiation::ChannelStatus::Active
                    {
                        active.insert(channel);
                    }
                }
            }
            if selected_channels
                .iter()
                .any(|entry| !active.contains(&entry.channel))
            {
                return v3_error(
                    "UNSUPPORTED_CHANNEL",
                    "one or more selected channels are not supported",
                );
            }
            if resources.iter().any(|resource| {
                !matches!(
                    resource.consistency,
                    bliss_playlist_guidance_spi::V3ResourceConsistency::Live
                )
            }) {
                return v3_error(
                    "UNSUPPORTED_RESOURCE_CONSISTENCY",
                    "resource snapshot and generation guards are not implemented",
                );
            }
            let legacy_resources = resources
                .iter()
                .map(|resource| bliss_playlist_guidance_spi::ResourceDescriptor {
                    kind: resource.kind.clone(),
                    path: resource.path.clone(),
                    access: resource.access.clone(),
                })
                .collect();
            let legacy_anchors = anchors
                .iter()
                .map(|anchor| bliss_playlist_guidance_spi::Anchor {
                    anchor_id: anchor.anchor_id.clone(),
                    track: anchor.track.candidate.clone(),
                })
                .collect();
            let legacy = GuidanceRequest::Prepare {
                spi_version: SPI_VERSION,
                job_id: "v3-session".into(),
                options: options.clone(),
                artifacts: artifacts.clone(),
                resources: legacy_resources,
                anchors: legacy_anchors,
            };
            let response = handle(&mut session.provider, legacy);
            if matches!(response, GuidanceResponse::Prepared { .. }) {
                session.prepare = Some(request);
            }
            serde_json::to_value(response).unwrap()
        }
        V3GuidanceRequest::Score {
            request_id,
            context,
            candidates,
            ..
        } if session.prepare.is_some() => {
            let prepare = session.prepare.as_ref().unwrap();
            if let Err(message) =
                bliss_playlist_guidance_spi::validate_v3_score_context(prepare, &request)
            {
                return v3_error("INVALID_CONTEXT", message);
            }
            let V3GuidanceRequest::Prepare {
                selected_channels, ..
            } = prepare
            else {
                unreachable!()
            };
            let manifest = match bliss_playlist_guidance_spi::decode_v3_manifest(
                &manifest_v3().to_string(),
                PROVIDER_ID,
            ) {
                Ok(manifest) => manifest,
                Err(error) => return v3_error("INVALID_MANIFEST", error.to_string()),
            };
            let report = match bliss_playlist_guidance_spi::negotiate_v3_report(
                PROVIDER_ID,
                session.describe.as_ref().unwrap(),
                &manifest,
                prepare,
                context.scope.clone(),
            ) {
                Ok(report) => report,
                Err(error) => return v3_error("NEGOTIATION_FAILED", error),
            };
            let active: BTreeSet<_> = selected_channels
                .iter()
                .filter(|entry| {
                    report
                        .channels
                        .get(&entry.channel)
                        .is_some_and(|diagnostic| {
                            diagnostic.status
                                == bliss_playlist_guidance_spi::negotiation::ChannelStatus::Active
                        })
                })
                .map(|entry| entry.channel.as_str())
                .collect();
            let candidates: Vec<_> = candidates
                .iter()
                .map(|candidate| candidate.candidate.clone())
                .collect();
            let mut response = session.provider.score(request_id, context, &candidates);
            if let GuidanceResponse::Scores { signals, .. } = &mut response {
                signals.retain(|signal| active.contains(signal.channel.as_str()));
            }
            let mut value = serde_json::to_value(response).unwrap();
            if let Some(signals) = value.get_mut("signals").and_then(|v| v.as_array_mut()) {
                for signal in signals {
                    let key = match signal.get("channel").and_then(|v| v.as_str()) {
                        Some("lastfm_artist")
                            if signal.get("rationale").and_then(|v| v.as_str())
                                == Some("source artist identity") =>
                        {
                            "lastfm.seed_artist"
                        }
                        Some("lastfm_artist") => "lastfm.similar_artist",
                        Some("lastfm_track") => "lastfm.similar_track",
                        _ => continue,
                    };
                    signal["explanations"] =
                        serde_json::json!([{"message_key": key, "parameters": {}}]);
                }
            }
            value
        }
        V3GuidanceRequest::Close { .. } if session.describe.is_some() => {
            serde_json::to_value(GuidanceResponse::Closed {
                provider_id: PROVIDER_ID.to_owned(),
            })
            .unwrap()
        }
        _ => v3_error("INVALID_PHASE", "request is out of sequence"),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [] => {}
        [command] if command == "persist-guidance-background" => {
            #[cfg(unix)]
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, 0, 10);
            }
            if run_background_persistence().is_err() {
                std::process::exit(1);
            }
            return;
        }
        [command, request_path] if command == "drain-guidance-background" => {
            #[cfg(unix)]
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, 0, 10);
            }
            if run_queued_drain(std::path::Path::new(request_path)).is_err() {
                std::process::exit(1);
            }
            return;
        }
        [command] if command == "version" => {
            println!("{PROGRAM} {PROVIDER_VERSION}");
            return;
        }
        [command, format] if command == "version" && format == "--json" => {
            println!("{}", version_metadata_json());
            return;
        }
        [command, library, graph] if command == "refresh-library-membership" => {
            #[cfg(unix)]
            // This is a standalone background worker; never lower the host's priority.
            unsafe {
                libc::setpriority(libc::PRIO_PROCESS, 0, 10);
            }
            if let Err(error) = bliss_guidance_lastfm::library_membership::refresh_coalesced(
                std::path::Path::new(library),
                std::path::Path::new(graph),
            ) {
                eprintln!("Last.fm library membership refresh failed: {error}");
                std::process::exit(1);
            }
            return;
        }
        [graph, command, request_flag, request_path]
            if graph == "graph" && request_flag == "--request" =>
        {
            let mut stdout = io::BufWriter::new(io::stdout().lock());
            if let Err(error) = bliss_guidance_lastfm::maintenance::run_graph_command(
                command,
                std::path::Path::new(request_path),
                &mut stdout,
            ) {
                let _ = writeln!(
                    stdout,
                    "{}",
                    serde_json::json!({
                        "schema_version": 1,
                        "state": "failed",
                        "error": error,
                    })
                );
                let _ = stdout.flush();
                std::process::exit(1);
            }
            return;
        }
        _ => {
            eprintln!("{}", usage());
            std::process::exit(2);
        }
    }
    let stdin = io::stdin();
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    let mut provider = Provider::default();
    let mut v3_session = V3Session::default();
    let mut negotiated_v3 = None;
    for line in stdin.lock().lines() {
        let line = match line {
            Ok(line) if !line.trim().is_empty() => line,
            Ok(_) => continue,
            Err(error) => {
                break_with_error(&mut stdout, "INPUT_FAILED", error.to_string());
                break;
            }
        };
        let is_v3 = serde_json::from_str::<serde_json::Value>(&line)
            .ok()
            .and_then(|value| value.get("spi_version").and_then(serde_json::Value::as_u64))
            == Some(u64::from(V3_SPI_VERSION));
        let response = if negotiated_v3.is_some_and(|version| version != is_v3) {
            v3_error(
                "UNSUPPORTED_SPI_VERSION",
                "protocol version cannot change during a session",
            )
        } else if is_v3 {
            match bliss_playlist_guidance_spi::decode_v3_request(&line) {
                Ok(request) => handle_v3(&mut v3_session, request),
                Err(error) => v3_error("INVALID_REQUEST", error.to_string()),
            }
        } else {
            serde_json::to_value(match bliss_playlist_guidance_spi::decode_request(&line) {
                Ok(request) => handle(&mut provider, request),
                Err(error) => GuidanceResponse::Error {
                    provider_id: Some(PROVIDER_ID.to_owned()),
                    code: "INVALID_REQUEST".to_owned(),
                    message: error.to_string(),
                    retryable: false,
                },
            })
            .unwrap()
        };
        if response["type"] == "manifest" {
            negotiated_v3 = Some(is_v3);
        }
        if writeln!(stdout, "{}", encode(&response).unwrap()).is_err() {
            break;
        }
        if stdout.flush().is_err() {
            break;
        }
        let pending = if is_v3 {
            v3_session.provider.pending_persistence.take()
        } else {
            provider.pending_persistence.take()
        };
        if let Some(pending) = pending {
            if let Err(error) = spawn_background_persistence(&pending) {
                if let Some(path) = pending["options"]["store_path"].as_str() {
                    let _ = report_persistence_error(path, &error);
                }
            }
        }
        if response["type"] == "closed" {
            break;
        }
    }
}

fn break_with_error(stdout: &mut impl Write, code: &str, message: String) {
    let response = GuidanceResponse::Error {
        provider_id: Some(PROVIDER_ID.to_owned()),
        code: code.to_owned(),
        message,
        retryable: false,
    };
    let _ = writeln!(stdout, "{}", encode(&response).unwrap());
    let _ = stdout.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use bliss_playlist_guidance_spi::ArtifactDescriptor;
    use sha2::{Digest, Sha256};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn persistence_report_notifies_local_listener_after_writing_file() {
        let dir = std::env::temp_dir().join(format!(
            "lastfm-notify-{}-{}",
            std::process::id(),
            FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let listener = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        listener
            .set_read_timeout(Some(std::time::Duration::from_millis(300)))
            .unwrap();
        std::fs::write(
            dir.join("persistence-notify-port"),
            listener.local_addr().unwrap().port().to_string(),
        )
        .unwrap();
        report_persistence_event(
            dir.join("graph.sqlite").to_str().unwrap(),
            "info",
            0,
            &serde_json::json!({"artist":"Faun"}),
        )
        .unwrap();
        let mut buffer = [0u8; 16];
        assert!(
            listener.recv_from(&mut buffer).is_ok(),
            "worker must wake the plugin after the report exists"
        );
        assert_eq!(
            std::fs::read_dir(dir.join("persistence-errors"))
                .unwrap()
                .count(),
            1
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn persistence_report_remains_available_without_listener() {
        let dir = std::env::temp_dir().join(format!(
            "lastfm-notify-offline-{}-{}",
            std::process::id(),
            FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        report_persistence_event(
            dir.join("graph.sqlite").to_str().unwrap(),
            "error",
            0,
            &serde_json::json!({"error":"locked"}),
        )
        .unwrap();
        assert_eq!(
            std::fs::read_dir(dir.join("persistence-errors"))
                .unwrap()
                .count(),
            1
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn version_metadata_identifies_lastfm_provider_and_spi() {
        let metadata = version_metadata_json();
        assert!(metadata.contains("\"program\":\"bliss-guidance-lastfm\""));
        assert!(metadata.contains("\"provider_id\":\"lastfm-guidance\""));
        assert!(metadata.contains("\"spi_version\":3"));
        assert!(metadata.contains("\"acquisition_modes\":[\"artifact\",\"direct\"]"));
        assert!(metadata.contains("\"offline_graph_schema_version\":4"));
        assert!(metadata.contains("\"lastmix_artist_persistence\":true"));
        assert!(
            metadata.contains("\"graph_commands\":[\"status\",\"sync\",\"compact\",\"delete\"]")
        );
        assert!(metadata.contains("\"lastfm_track\":[\"bounded_influence\"]"));
        assert!(metadata.contains("\"lastfm_artist\":[\"bounded_influence\",\"target_share\"]"));
    }

    fn fixture_path() -> PathBuf {
        std::env::temp_dir().join(format!(
            "bliss-guidance-lastfm-{}-{}-{}.json",
            std::process::id(),
            PROVIDER_VERSION.replace('.', "-"),
            FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed),
        ))
    }

    fn api_key_environment_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    fn artifact_descriptor(path: &std::path::Path) -> ArtifactDescriptor {
        let bytes = fs::read(path).unwrap();
        ArtifactDescriptor {
            kind: "resolved-lastfm-evidence-v1".to_owned(),
            path: path.to_string_lossy().into_owned(),
            sha256: format!("{:x}", Sha256::digest(bytes)),
        }
    }

    #[test]
    fn v3_describe_advertises_the_existing_similarity_channels() {
        let mut session = V3Session::default();
        let request = bliss_playlist_guidance_spi::decode_v3_request(
            r#"{"type":"describe","spi_version":3,"protocol":"bliss-guidance-jsonl-v3","supported_scopes":["global","edge"],"supported_host_policies":["bounded_influence","target_share"],"preparation_capabilities":[]}"#,
        ).unwrap();
        let manifest = handle_v3(&mut session, request);
        assert_eq!(manifest["spi_version"], 3);
        assert_eq!(manifest["protocol"], "bliss-guidance-jsonl-v3");
        assert!(manifest["channels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|channel| channel["channel"] == "lastfm_track"));
        assert!(manifest["channels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|channel| channel["channel"] == "lastfm_artist"));
    }

    #[test]
    fn v3_artifact_session_scores_only_selected_channels_and_admitted_candidates() {
        let path = fixture_path();
        fs::write(&path, serde_json::to_vec(&serde_json::json!({"schema_version":1,"edges":[
            {"source":{"kind":"track","id":"source-a"},"resolved_candidate_id":"candidate-1", "raw_score":0.9,"identity_confidence":0.8}
        ]})).unwrap()).unwrap();
        let decode = |value: serde_json::Value| {
            bliss_playlist_guidance_spi::decode_v3_request(&value.to_string()).unwrap()
        };
        let mut session = V3Session::default();
        let describe = decode(serde_json::json!({"type":"describe", "spi_version":3,
            "protocol":"bliss-guidance-jsonl-v3", "supported_scopes":["global","edge"],
            "supported_host_policies":["bounded_influence","target_share"], "preparation_capabilities":[]}));
        assert_eq!(handle_v3(&mut session, describe)["type"], "manifest");
        let prepare = decode(
            serde_json::json!({"type":"prepare", "spi_version":3, "job_id":"test",
            "options":{"acquisition_mode":"artifact"}, "artifacts":[artifact_descriptor(&path)],
            "resources":[], "anchors":[{"anchor_id":"source-a","candidate_id":"source-a"}],
            "selected_channels":[{"channel":"lastfm_track","policy":"bounded_influence","weight":0.5}]}),
        );
        let prepared = handle_v3(&mut session, prepare);
        assert_eq!(prepared["type"], "prepared", "{prepared}");
        let score = decode(
            serde_json::json!({"type":"score", "spi_version":3,"request_id":"r1",
            "context":{"scope":"edge","left_anchor_id":"source-a","right_anchor_id":null,"context_track_ids":[]},
            "candidates":[{"candidate_id":"candidate-1"},{"candidate_id":"unmatched"}]}),
        );
        let scored = handle_v3(&mut session, score);
        assert_eq!(scored["type"], "scores", "{scored}");
        assert_eq!(scored["signals"].as_array().unwrap().len(), 1);
        assert_eq!(scored["signals"][0]["candidate_id"], "candidate-1");
        assert_eq!(scored["signals"][0]["channel"], "lastfm_track");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn manifest_identifies_guidance_provider() {
        let manifest = Provider::manifest();
        assert_eq!(manifest.provider_id, "lastfm-guidance");
        assert_eq!(manifest.protocol, PROTOCOL_NAME);
        assert_eq!(
            manifest.capabilities,
            vec![
                Capability::GlobalCandidateGuidance,
                Capability::EdgeCandidateGuidance,
            ]
        );
        assert_eq!(
            manifest
                .channels
                .iter()
                .map(|channel| channel.channel.as_str())
                .collect::<Vec<_>>(),
            vec!["lastfm_track", "lastfm_artist"]
        );
    }

    #[test]
    fn manifest_declares_artist_policy_capability_without_making_policy_provider_state() {
        let manifest = Provider::manifest();
        let track = manifest
            .channels
            .iter()
            .find(|channel| channel.channel == "lastfm_track")
            .unwrap();
        let artist = manifest
            .channels
            .iter()
            .find(|channel| channel.channel == "lastfm_artist")
            .unwrap();

        assert_eq!(
            track.supported_host_policies,
            vec![HostPolicyKind::BoundedInfluence]
        );
        assert_eq!(
            artist.supported_host_policies,
            vec![
                HostPolicyKind::BoundedInfluence,
                HostPolicyKind::TargetShare
            ]
        );
    }

    #[test]
    fn manifest_declares_trusted_direct_prepare_options_without_an_api_key_property() {
        let schema = Provider::manifest().configuration_schema.unwrap();
        let properties = schema
            .get("properties")
            .and_then(serde_json::Value::as_object)
            .unwrap();
        assert!(properties.contains_key("acquisition_mode"));
        assert!(properties.contains_key("store_path"));
        assert!(properties.contains_key("retrieval_policy"));
        assert!(properties.contains_key("max_concurrent_requests"));
        assert_eq!(properties["budget_bytes"]["minimum"], 1);
        assert!(properties["budget_bytes"].get("maximum").is_none());
        assert!(!properties.contains_key("api_key"));
    }

    #[test]
    fn lastmix_prepare_schedules_unfiltered_artist_observations_without_graph_io() {
        let artifact_path = fixture_path();
        fs::write(
            &artifact_path,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 1,
                "edges": [],
                "artist_observations": [{"artist":"Seed", "artist_mbid":"seed-id", "similar":[
                    {"name":"Related", "mbid":"related-id", "score":0.8}
                ]}]
            }))
            .unwrap(),
        )
        .unwrap();
        let graph_path = fixture_path().with_extension("sqlite");
        let mut provider = Provider::default();
        let response = handle(
            &mut provider,
            GuidanceRequest::Prepare {
                spi_version: SPI_VERSION,
                job_id: "lastmix-persistence".to_owned(),
                options: serde_json::json!({"acquisition_mode":"artifact", "lastmix_graph_persistence":true,
                "store_path":graph_path, "storage_scope":"all_returned_artists", "budget_bytes":100000000}),
                artifacts: vec![artifact_descriptor(&artifact_path)],
                resources: vec![],
                anchors: vec![],
            },
        );
        assert!(matches!(response, GuidanceResponse::Prepared { .. }));
        assert!(
            provider.pending_persistence.is_some(),
            "artist observations must be scheduled for detached persistence"
        );
        assert!(
            !graph_path.exists(),
            "preparation must not perform graph writes"
        );
        let _ = fs::remove_file(artifact_path);
    }

    #[test]
    fn artifact_prepare_never_opens_or_creates_direct_graph_files() {
        let artifact_path = fixture_path();
        fs::write(
            &artifact_path,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 1,
                "edges": []
            }))
            .unwrap(),
        )
        .unwrap();
        let graph_path = fixture_path().with_extension("sqlite");
        let legacy_path = fixture_path().with_extension("legacy.json");
        let mut provider = Provider::default();
        let response = handle(
            &mut provider,
            GuidanceRequest::Prepare {
                spi_version: SPI_VERSION,
                job_id: "artifact-no-graph-io".to_owned(),
                options: serde_json::json!({
                    "acquisition_mode": "artifact",
                    "store_path": graph_path,
                    "legacy_cache_path": legacy_path,
                }),
                artifacts: vec![artifact_descriptor(&artifact_path)],
                resources: vec![],
                anchors: vec![],
            },
        );

        assert!(matches!(response, GuidanceResponse::Prepared { .. }));
        assert!(!graph_path.exists());
        assert!(!legacy_path.exists());
        let _ = fs::remove_file(artifact_path);
    }

    #[test]
    fn optional_anchor_artist_continuity_matches_only_the_active_seed_context() {
        let path = fixture_path();
        fs::write(&path, br#"{"schema_version":1,"edges":[]}"#).unwrap();
        let anchors: Vec<bliss_playlist_guidance_spi::Anchor> =
            serde_json::from_value(serde_json::json!([
                {"anchor_id":"seed-1", "candidate_id":"source-1", "artist":"  Seed Artist  "},
                {"anchor_id":"seed-2", "candidate_id":"source-2", "artist":"Other Artist"}
            ]))
            .unwrap();
        let candidates: Vec<Candidate> = serde_json::from_value(serde_json::json!([
            {"candidate_id":"same", "artist":"seed artist"},
            {"candidate_id":"other", "artist":"Other Artist"},
            {"candidate_id":"unknown"}
        ]))
        .unwrap();
        let context = bliss_playlist_guidance_spi::ScoreContext {
            scope: GuidanceScope::Global,
            left_anchor_id: None,
            right_anchor_id: None,
            context_track_ids: vec!["seed-1".to_owned()],
        };
        for enabled in [false, true] {
            let mut provider = Provider::default();
            let prepared = handle(
                &mut provider,
                GuidanceRequest::Prepare {
                    spi_version: SPI_VERSION,
                    job_id: "job".into(),
                    options: serde_json::json!({"acquisition_mode":"artifact", "include_seed_artist":enabled}),
                    artifacts: vec![artifact_descriptor(&path)],
                    resources: vec![],
                    anchors: anchors.clone(),
                },
            );
            assert!(matches!(prepared, GuidanceResponse::Prepared { .. }));
            let GuidanceResponse::Scores { signals, .. } =
                provider.score("r", &context, &candidates)
            else {
                panic!("expected scores")
            };
            assert_eq!(signals.len(), usize::from(enabled));
            if enabled {
                assert_eq!(signals[0].candidate_id, "same");
                assert_eq!(signals[0].channel, "lastfm_artist");
                assert_eq!(signals[0].score, 1.0);
            }
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_uses_either_available_anchor_and_ignores_unresolved_edges() {
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [
                {
                    "source": {"kind": "track", "id": "source-a"},
                    "resolved_candidate_id": "candidate-1",
                    "raw_score": 0.9,
                    "identity_confidence": 0.8,
                    "observed_at": "2026-09-17T00:00:00Z"
                },
                {
                    "source": {"kind": "track", "id": "source-a"},
                    "raw_score": 1.0
                }
            ]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();

        let mut provider = Provider::default();
        let descriptor = artifact_descriptor(&path);
        provider
            .prepare_with_anchors(&[descriptor], &[], &[])
            .unwrap();
        let context = bliss_playlist_guidance_spi::ScoreContext {
            scope: GuidanceScope::Edge,
            left_anchor_id: Some("missing-source".to_owned()),
            right_anchor_id: Some("source-a".to_owned()),
            context_track_ids: vec![],
        };
        let candidates = vec![Candidate {
            candidate_id: "candidate-1".to_owned(),
            lms_urlmd5: None,
            database_file: None,
            title: None,
            artist: None,
            album: None,
            recording_mbid: None,
            artist_mbids: vec![],
        }];
        let response = provider.score("request-1", &context, &candidates);
        match response {
            GuidanceResponse::Scores { signals, .. } => {
                assert_eq!(signals.len(), 1);
                assert!((signals[0].score - 0.72).abs() < f64::EPSILON);
                assert!((signals[0].confidence - 0.8).abs() < f64::EPSILON);
            }
            other => panic!("expected scores response, got {other:?}"),
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_uses_resolved_recording_edges_written_by_better_call_bliss() {
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [{
                "source": {"kind": "recording", "id": "lms-track-42"},
                "resolved_candidate_id": "bliss-row-7",
                "raw_score": 0.9,
                "identity_confidence": 1.0
            }]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();

        let mut provider = Provider::default();
        provider
            .prepare_with_anchors(&[artifact_descriptor(&path)], &[], &[])
            .unwrap();
        let response = provider.score(
            "recording-edge",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Global,
                left_anchor_id: None,
                right_anchor_id: None,
                context_track_ids: vec!["lms-track-42".to_owned()],
            },
            &[Candidate {
                candidate_id: "bliss-row-7".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: None,
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            }],
        );

        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected scores response");
        };
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].candidate_id, "bliss-row-7");
        assert_eq!(signals[0].channel, "lastfm_track");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_uses_global_context_track_ids_when_no_edge_anchor_is_set() {
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [{
                "source": {"kind": "artist", "id": "source-b"},
                "resolved_candidate_id": "candidate-1",
                "raw_score": 0.8,
                "identity_confidence": 1.0
            }]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();

        let mut provider = Provider::default();
        provider
            .prepare_with_anchors(&[artifact_descriptor(&path)], &[], &[])
            .unwrap();
        let response = provider.score(
            "request-global",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Global,
                left_anchor_id: None,
                right_anchor_id: None,
                context_track_ids: vec!["source-a".to_owned(), "source-b".to_owned()],
            },
            &[Candidate {
                candidate_id: "candidate-1".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: None,
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            }],
        );

        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected scores response");
        };
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].channel, "lastfm_artist");
        assert_eq!(signals[0].scope, GuidanceScope::Global);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_expands_a_track_context_to_its_anchor_artist_mbid() {
        // Better Call Bliss asks global guidance with LMS track IDs, while its
        // Last.fm artist.getSimilar observations are keyed by artist IDs. The
        // provider must use the SPI prepare anchors to bridge those identities.
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [{
                "source": {
                    "kind": "artist",
                    "id": "artist:layla-zoe",
                    "mbid": "artist-mbid-1",
                    "name": "Layla Zoe"
                },
                "resolved_candidate_id": "bliss-row-51431",
                "raw_score": 0.8,
                "identity_confidence": 1.0
            }]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();

        let anchor = bliss_playlist_guidance_spi::Anchor {
            anchor_id: "lms-track-2623395".to_owned(),
            track: Candidate {
                candidate_id: "lms-track-2623395".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: Some("Layla Zoe".to_owned()),
                album: None,
                recording_mbid: None,
                artist_mbids: vec!["artist-mbid-1".to_owned()],
            },
        };
        let mut provider = Provider::default();
        provider
            .prepare_with_anchors(&[artifact_descriptor(&path)], &[], &[anchor])
            .unwrap();

        let response = provider.score(
            "artist-via-track-context",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Global,
                left_anchor_id: None,
                right_anchor_id: None,
                context_track_ids: vec!["lms-track-2623395".to_owned()],
            },
            &[Candidate {
                candidate_id: "bliss-row-51431".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: None,
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            }],
        );

        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected scores response");
        };
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].channel, "lastfm_artist");
        assert_eq!(signals[0].candidate_id, "bliss-row-51431");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_expands_an_edge_anchor_to_its_artist_relation() {
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [{
                "source": {
                    "kind": "artist",
                    "id": "artist:layla-zoe",
                    "mbid": "artist-mbid-1"
                },
                "resolved_candidate_id": "bliss-row-51431",
                "raw_score": 0.8
            }]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();
        let anchor = bliss_playlist_guidance_spi::Anchor {
            anchor_id: "lms-track-2623395".to_owned(),
            track: Candidate {
                candidate_id: "lms-track-2623395".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: Some("Layla Zoe".to_owned()),
                album: None,
                recording_mbid: None,
                artist_mbids: vec!["artist-mbid-1".to_owned()],
            },
        };
        let mut provider = Provider::default();
        provider
            .prepare_with_anchors(&[artifact_descriptor(&path)], &[], &[anchor])
            .unwrap();

        let response = provider.score(
            "artist-via-edge-anchor",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Edge,
                left_anchor_id: Some("lms-track-2623395".to_owned()),
                right_anchor_id: None,
                context_track_ids: vec![],
            },
            &[Candidate {
                candidate_id: "bliss-row-51431".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: None,
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            }],
        );

        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected scores response");
        };
        assert_eq!(signals.len(), 1);
        assert_eq!(signals[0].channel, "lastfm_artist");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn prepare_rejects_a_lastfm_artifact_with_an_invalid_hash() {
        let path = fixture_path();
        fs::write(&path, br#"{"schema_version":1,"edges":[]}"#).unwrap();
        let mut descriptor = artifact_descriptor(&path);
        descriptor.sha256 = "0".repeat(64);

        let mut provider = Provider::default();
        let error = provider
            .prepare_with_anchors(&[descriptor], &[], &[])
            .unwrap_err();

        assert!(error.contains("sha256"));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn score_preserves_independent_track_and_artist_channels() {
        let path = fixture_path();
        let artifact = serde_json::json!({
            "schema_version": 1,
            "edges": [
                {
                    "source": {"kind": "track", "id": "source-a"},
                    "resolved_candidate_id": "candidate-1",
                    "raw_score": 0.9,
                    "identity_confidence": 0.8
                },
                {
                    "source": {"kind": "artist", "id": "source-a"},
                    "resolved_candidate_id": "candidate-1",
                    "raw_score": 0.7,
                    "identity_confidence": 0.9
                }
            ]
        });
        fs::write(&path, serde_json::to_vec(&artifact).unwrap()).unwrap();

        let mut provider = Provider::default();
        provider
            .prepare_with_anchors(&[artifact_descriptor(&path)], &[], &[])
            .unwrap();
        let response = provider.score(
            "request-1",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Edge,
                left_anchor_id: Some("source-a".to_owned()),
                right_anchor_id: None,
                context_track_ids: vec![],
            },
            &[Candidate {
                candidate_id: "candidate-1".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: None,
                artist: None,
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            }],
        );

        let GuidanceResponse::Scores { signals, .. } = response else {
            panic!("expected scores response");
        };
        assert_eq!(signals.len(), 2);
        assert_eq!(signals[0].channel, "lastfm_artist");
        assert_eq!(signals[1].channel, "lastfm_track");
        let _ = fs::remove_file(path);
    }

    #[test]
    fn direct_prepare_options_keep_api_key_outside_json_and_require_process_environment() {
        let _api_key_environment = api_key_environment_lock();
        let options = serde_json::json!({
            "acquisition_mode": "direct",
            "store_path": "/trusted/cache/lastfm-guidance.sqlite",
            "request_deadline_ms": 5000,
            "max_concurrent_requests": 2
        });
        let parsed = crate::direct::DirectOptions::from_prepare_options(&options).unwrap();
        assert_eq!(parsed.artist_result_limit.value(), 25);
        assert!(parsed.api_key_from_environment().is_err());
        assert!(!serde_json::to_string(&options).unwrap().contains("api_key"));
    }

    #[test]
    fn direct_lastfm_parser_prefers_mbid_identities_without_retaining_api_configuration() {
        let payload = serde_json::json!({
            "similartracks": {"track": [{
                "name": "Related Song", "mbid": "recording-mbid-2", "match": 0.9,
                "artist": {"name": "Related Artist", "mbid": "artist-mbid-2"}
            }]}
        });
        let tracks = bliss_guidance_lastfm::lastfm_api::parse_similar_tracks(&payload).unwrap();
        assert_eq!(tracks.len(), 1);
        assert_eq!(
            tracks[0].recording_mbid.as_deref(),
            Some("recording-mbid-2")
        );
        assert_eq!(tracks[0].artist_mbid.as_deref(), Some("artist-mbid-2"));
        assert!(!format!("{tracks:?}").contains("api_key"));
    }

    #[test]
    fn direct_lastfm_parser_negative_caches_unknown_tracks_and_artists() {
        let not_found = serde_json::json!({"error": 6, "message": "not found"});
        assert!(
            bliss_guidance_lastfm::lastfm_api::parse_similar_tracks(&not_found)
                .unwrap()
                .is_empty()
        );
        assert!(
            bliss_guidance_lastfm::lastfm_api::parse_similar_artists(&not_found)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn direct_lastfm_client_queries_a_trusted_endpoint_without_exposing_the_api_key_in_errors() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 4096];
            let received = stream.read(&mut request).unwrap();
            let request = String::from_utf8_lossy(&request[..received]);
            assert!(request.contains("method=track.getSimilar"));
            assert!(request.contains("limit=25"));
            let body = r#"{"similartracks":{"track":[{"name":"Related Song","mbid":"recording-mbid-2","match":0.9,"artist":{"name":"Related Artist","mbid":"artist-mbid-2"}}]}}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        });

        let client = bliss_guidance_lastfm::lastfm_api::LastFmClient::new(
            &endpoint,
            "test-api-key",
            Duration::from_secs(2),
        )
        .unwrap();
        let tracks = client
            .similar_tracks("Seed Artist", "Seed Song", Some("recording-mbid-1"), None)
            .unwrap();
        assert_eq!(tracks.results[0].title, "Related Song");
        server.join().unwrap();
    }

    #[test]
    fn direct_prepare_freezes_lastfm_relations_and_score_makes_no_network_request() {
        let _api_key_environment = api_key_environment_lock();
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0_u8; 4096];
                let received = stream.read(&mut request).unwrap();
                let request = String::from_utf8_lossy(&request[..received]);
                let body = if request.contains("method=track.getSimilar") {
                    r#"{"similartracks":{"track":[{"name":"Related Song","mbid":"recording-mbid-2","match":0.9,"artist":{"name":"Related Artist","mbid":"artist-mbid-2"}}]}}"#
                } else {
                    assert!(request.contains("method=artist.getSimilar"));
                    r#"{"similarartists":{"artist":[{"name":"Related Artist","mbid":"artist-mbid-2","match":0.8}]}}"#
                };
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
            }
        });
        let cache_path = fixture_path();
        std::env::set_var(crate::direct::API_KEY_ENVIRONMENT, "test-api-key");
        let options = serde_json::json!({
            "acquisition_mode": "direct", "api_endpoint": endpoint,
            "store_path": cache_path,
            "request_deadline_ms": 5000, "max_concurrent_requests": 2,
            "diagnostic_level": "debug",
        });
        let anchors = vec![bliss_playlist_guidance_spi::Anchor {
            anchor_id: "lms-track-1".to_owned(),
            track: Candidate {
                candidate_id: "lms-track-1".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: Some("Seed Song".to_owned()),
                artist: Some("Seed Artist".to_owned()),
                album: None,
                recording_mbid: Some("recording-mbid-1".to_owned()),
                artist_mbids: vec!["artist-mbid-1".to_owned()],
            },
        }];
        let mut provider = Provider::default();
        let (_, prepare_diagnostics) = provider.prepare_direct(&options, &anchors).unwrap();
        server.join().unwrap();

        let prepare_events = prepare_diagnostics.details.as_ref().unwrap()["log_events_v1"]
            .as_array()
            .unwrap();
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "lastfm_lookup_requested"));
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "lastfm_lookup_completed"));
        assert!(prepare_events
            .iter()
            .any(|event| event["event"] == "lastfm_response_json"));
        assert!(!serde_json::to_string(prepare_events)
            .unwrap()
            .contains("test-api-key"));

        let response = provider.score(
            "direct-score",
            &bliss_playlist_guidance_spi::ScoreContext {
                scope: GuidanceScope::Global,
                left_anchor_id: None,
                right_anchor_id: None,
                context_track_ids: vec!["lms-track-1".to_owned()],
            },
            &[Candidate {
                candidate_id: "candidate-1".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: Some("Related Song".to_owned()),
                artist: Some("Related Artist".to_owned()),
                album: None,
                recording_mbid: Some("recording-mbid-2".to_owned()),
                artist_mbids: vec!["artist-mbid-2".to_owned()],
            }],
        );
        let GuidanceResponse::Scores {
            signals,
            diagnostics,
            ..
        } = response
        else {
            panic!("expected scores");
        };
        assert_eq!(signals.len(), 2);
        assert_eq!(signals[0].channel, "lastfm_artist");
        assert_eq!(signals[1].channel, "lastfm_track");
        assert!(diagnostics.details.as_ref().unwrap()["log_events_v1"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["event"] == "lastfm_scoring_completed"));
        std::env::remove_var(crate::direct::API_KEY_ENVIRONMENT);
        let _ = fs::remove_file(cache_path);
    }

    #[test]
    fn direct_prepare_uses_the_configured_bounded_request_concurrency() {
        let _api_key_environment = api_key_environment_lock();
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::thread;
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let server = thread::spawn({
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            move || {
                let mut handlers = Vec::new();
                for _ in 0..4 {
                    let (mut stream, _) = listener.accept().unwrap();
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    handlers.push(thread::spawn(move || {
                        let mut request = [0_u8; 4096];
                        let received = stream.read(&mut request).unwrap();
                        let request = String::from_utf8_lossy(&request[..received]);
                        let now_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now_active, Ordering::SeqCst);
                        thread::sleep(Duration::from_millis(100));
                        active.fetch_sub(1, Ordering::SeqCst);
                        let body = if request.contains("method=track.getSimilar") {
                            r#"{"similartracks":{"track":[]}}"#
                        } else {
                            assert!(request.contains("method=artist.getSimilar"));
                            r#"{"similarartists":{"artist":[]}}"#
                        };
                        write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
                    }));
                }
                for handler in handlers {
                    handler.join().unwrap();
                }
            }
        });
        let cache_path = fixture_path();
        std::env::set_var(crate::direct::API_KEY_ENVIRONMENT, "test-api-key");
        let options = serde_json::json!({
            "acquisition_mode": "direct", "api_endpoint": endpoint,
            "store_path": cache_path,
            "request_deadline_ms": 5000, "max_concurrent_requests": 2,
        });
        let anchors = ["one", "two"]
            .into_iter()
            .map(|suffix| bliss_playlist_guidance_spi::Anchor {
                anchor_id: format!("anchor-{suffix}"),
                track: Candidate {
                    candidate_id: format!("anchor-{suffix}"),
                    lms_urlmd5: None,
                    database_file: None,
                    title: Some(format!("Seed Song {suffix}")),
                    artist: Some(format!("Seed Artist {suffix}")),
                    album: None,
                    recording_mbid: None,
                    artist_mbids: vec![],
                },
            })
            .collect::<Vec<_>>();

        let mut provider = Provider::default();
        provider.prepare_direct(&options, &anchors).unwrap();
        server.join().unwrap();

        assert_eq!(peak.load(Ordering::SeqCst), 2);
        std::env::remove_var(crate::direct::API_KEY_ENVIRONMENT);
        let _ = fs::remove_file(cache_path);
    }

    #[test]
    fn direct_prepare_retries_a_transient_lastfm_rate_limit() {
        let _api_key_environment = api_key_environment_lock();
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;
        use std::time::{Duration, Instant};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut requests = 0;
            while requests < 4 && Instant::now() < deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        let mut request = [0_u8; 4096];
                        let received = stream.read(&mut request).unwrap();
                        let request = String::from_utf8_lossy(&request[..received]);
                        let status = if requests % 2 == 0 { 429 } else { 200 };
                        let body = if status == 429 {
                            r#"{"error":29,"message":"Rate limit exceeded"}"#
                        } else if request.contains("method=track.getSimilar") {
                            r#"{"similartracks":{"track":[]}}"#
                        } else {
                            r#"{"similarartists":{"artist":[]}}"#
                        };
                        write!(stream, "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", status, if status == 200 { "OK" } else { "Too Many Requests" }, body.len(), body).unwrap();
                        requests += 1;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(error) => panic!("mock Last.fm listener failed: {error}"),
                }
            }
            requests
        });
        let cache_path = fixture_path();
        std::env::set_var(crate::direct::API_KEY_ENVIRONMENT, "test-api-key");
        let options = serde_json::json!({
            "acquisition_mode": "direct", "api_endpoint": endpoint,
            "store_path": cache_path,
            "request_deadline_ms": 5000, "max_concurrent_requests": 1,
        });
        let anchors = vec![bliss_playlist_guidance_spi::Anchor {
            anchor_id: "anchor-one".to_owned(),
            track: Candidate {
                candidate_id: "anchor-one".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: Some("Seed Song".to_owned()),
                artist: Some("Seed Artist".to_owned()),
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            },
        }];

        let mut provider = Provider::default();
        assert!(provider.prepare_direct(&options, &anchors).is_ok());
        assert_eq!(server.join().unwrap(), 4);
        std::env::remove_var(crate::direct::API_KEY_ENVIRONMENT);
        let _ = fs::remove_file(cache_path);
    }

    #[test]
    fn direct_prepare_degrades_to_neutral_guidance_when_lastfm_is_unavailable() {
        let _api_key_environment = api_key_environment_lock();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let cache_path = fixture_path();
        std::env::set_var(crate::direct::API_KEY_ENVIRONMENT, "test-api-key");
        let options = serde_json::json!({
            "acquisition_mode": "direct", "api_endpoint": endpoint,
            "store_path": cache_path,
            "request_deadline_ms": 1000, "max_concurrent_requests": 2,
        });
        let anchors = vec![bliss_playlist_guidance_spi::Anchor {
            anchor_id: "anchor-one".to_owned(),
            track: Candidate {
                candidate_id: "anchor-one".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: Some("Seed Song".to_owned()),
                artist: Some("Seed Artist".to_owned()),
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            },
        }];

        let mut provider = Provider::default();
        let (_, diagnostics) = provider.prepare_direct(&options, &anchors).unwrap();
        assert_eq!(diagnostics.state.as_deref(), Some("partial"));
        assert_eq!(diagnostics.failure_count, 2);
        std::env::remove_var(crate::direct::API_KEY_ENVIRONMENT);
        let _ = fs::remove_file(cache_path);
    }

    #[test]
    fn direct_prepare_never_serializes_the_process_only_api_key() {
        let _api_key_environment = api_key_environment_lock();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let cache_path = fixture_path();
        let secret = "lastfm-secret-must-not-escape";
        std::env::set_var(crate::direct::API_KEY_ENVIRONMENT, secret);
        let options = serde_json::json!({
            "acquisition_mode": "direct", "api_endpoint": endpoint,
            "store_path": cache_path,
            "request_deadline_ms": 1000, "max_concurrent_requests": 1,
        });
        let anchors = vec![bliss_playlist_guidance_spi::Anchor {
            anchor_id: "anchor-one".to_owned(),
            track: Candidate {
                candidate_id: "anchor-one".to_owned(),
                lms_urlmd5: None,
                database_file: None,
                title: Some("Seed Song".to_owned()),
                artist: Some("Seed Artist".to_owned()),
                album: None,
                recording_mbid: None,
                artist_mbids: vec![],
            },
        }];

        let mut provider = Provider::default();
        let (snapshot_id, diagnostics) = provider.prepare_direct(&options, &anchors).unwrap();
        let cache = std::fs::read(&cache_path).unwrap_or_default();
        let serialized = serde_json::to_string(&serde_json::json!({
            "options": options,
            "snapshot_id": snapshot_id,
            "diagnostics": diagnostics,
        }))
        .unwrap();
        assert!(!serialized.contains(secret));
        assert!(!cache
            .windows(secret.len())
            .any(|window| window == secret.as_bytes()));
        std::env::remove_var(crate::direct::API_KEY_ENVIRONMENT);
        let _ = fs::remove_file(cache_path);
    }
}
