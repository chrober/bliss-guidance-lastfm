use crate::freshness::{
    artist_observation_is_fresh, canonical_artist_payload_hash, expires_at, FreshnessClass,
};
use crate::lastfm_api::{
    ArtistLimit, LastFmClient, LastFmError, ResponseEnvelope, ResponseStatus, SimilarArtist,
    SimilarTrack, Validators,
};
use crate::store::{
    ArtistEdgeWrite, ArtistIdentity, ArtistObservationRecord, ArtistObservationWrite, GraphStore,
    LastMixEdgeWrite, LastMixObservationWrite, ObservationStatus, ObservationValidation,
};
use bliss_playlist_guidance_spi::{Anchor, Candidate, Diagnostics, ScoreContext};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const API_KEY_ENVIRONMENT: &str = "BLISS_GUIDANCE_LASTFM_API_KEY";
const MAX_TRANSIENT_RETRIES: u8 = 2;
const RETRY_BACKOFF_MILLIS: u64 = 100;
const MAX_LOG_EVENTS: usize = 64;

fn wants_info(level: &str) -> bool {
    matches!(level, "info" | "debug")
}

fn wants_debug(level: &str) -> bool {
    level == "debug"
}

// The remaining parameters mirror the optional fields of guidance_log_event_v1.
#[allow(clippy::too_many_arguments)]
fn push_log_event(
    events: &mut Vec<Value>,
    level: &str,
    event: &str,
    operation: Option<&str>,
    source: Option<Value>,
    cache_state: Option<&str>,
    result_count: Option<usize>,
    details: Option<Value>,
) {
    if events.len() >= MAX_LOG_EVENTS {
        if matches!(level, "warning" | "error") {
            if let Some(index) = events
                .iter()
                .position(|value| value["level"] == "debug")
                .or_else(|| events.iter().position(|value| value["level"] == "info"))
            {
                events.remove(index);
            } else {
                return;
            }
        } else {
            return;
        }
    }
    events.push(serde_json::json!({
        "event_version": "guidance_log_event_v1",
        "level": level,
        "phase": "prepare",
        "event": event,
        "provider_id": "lastfm-guidance",
        "operation": operation,
        "source": source,
        "cache_state": cache_state,
        "result_count": result_count,
        "details": details,
    }));
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectOptions {
    pub api_endpoint: String,
    pub store_path: String,
    pub library_db_path: Option<String>,
    pub legacy_cache_path: Option<String>,
    pub retrieval_policy: RetrievalPolicy,
    pub artist_result_limit: ArtistLimit,
    pub storage_scope: StorageScope,
    pub request_deadline_ms: u64,
    pub max_concurrent_requests: usize,
    pub budget_bytes: u64,
    pub artist_refresh_days: Option<u32>,
    pub empty_artist_refresh_days: Option<u32>,
    pub diagnostic_level: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetrievalPolicy {
    OnlineWithCache,
    OfflinePreferred,
    OfflineOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageScope {
    AllReturnedArtists,
    LocalArtistsOnly,
}

impl DirectOptions {
    pub fn from_prepare_options(options: &Value) -> Result<Self, String> {
        let object = options
            .as_object()
            .ok_or_else(|| "direct Last.fm options must be an object".to_owned())?;
        if object.get("acquisition_mode").and_then(Value::as_str) != Some("direct") {
            return Err("direct Last.fm acquisition mode is required".to_owned());
        }
        let store_path = object
            .get("store_path")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "trusted Last.fm graph path is required".to_owned())?;
        let api_endpoint = object
            .get("api_endpoint")
            .and_then(Value::as_str)
            .unwrap_or("https://ws.audioscrobbler.com/2.0/")
            .trim_end_matches('/')
            .to_owned();
        if !(api_endpoint.starts_with("https://") || api_endpoint.starts_with("http://")) {
            return Err("trusted Last.fm endpoint is invalid".to_owned());
        }
        let retrieval_policy = match object
            .get("retrieval_policy")
            .and_then(Value::as_str)
            .unwrap_or("online_with_cache")
        {
            "online_with_cache" => RetrievalPolicy::OnlineWithCache,
            "offline_preferred" => RetrievalPolicy::OfflinePreferred,
            "offline_only" => RetrievalPolicy::OfflineOnly,
            _ => return Err("direct Last.fm retrieval policy is invalid".to_owned()),
        };
        let artist_result_limit = object
            .get("artist_result_limit")
            .and_then(Value::as_u64)
            .unwrap_or(25)
            .try_into()
            .map(ArtistLimit::from_value)
            .map_err(|_| "direct Last.fm artist result limit is invalid".to_owned())?;
        let storage_scope = match object
            .get("storage_scope")
            .and_then(Value::as_str)
            .unwrap_or("all_returned_artists")
        {
            "all_returned_artists" => StorageScope::AllReturnedArtists,
            "local_artists_only" => StorageScope::LocalArtistsOnly,
            _ => return Err("direct Last.fm storage scope is invalid".to_owned()),
        };
        let request_deadline_ms = integer_option(object, "request_deadline_ms", 100, 60_000)?;
        let max_concurrent_requests = integer_option(object, "max_concurrent_requests", 1, 8)?;
        let budget_bytes = object
            .get("budget_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(100_000_000);
        let diagnostic_level = object
            .get("diagnostic_level")
            .and_then(Value::as_str)
            .filter(|value| matches!(*value, "warning" | "info" | "debug"))
            .unwrap_or("warning")
            .to_owned();
        Ok(Self {
            api_endpoint,
            store_path: store_path.to_owned(),
            library_db_path: object
                .get("library_db_path")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            legacy_cache_path: object
                .get("legacy_cache_path")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_owned),
            retrieval_policy,
            artist_result_limit,
            storage_scope,
            request_deadline_ms,
            max_concurrent_requests: max_concurrent_requests as usize,
            budget_bytes,
            artist_refresh_days: optional_refresh_days(object, "artist_refresh_days")?,
            empty_artist_refresh_days: optional_refresh_days(object, "empty_artist_refresh_days")?,
            diagnostic_level,
        })
    }

    pub fn api_key_from_environment(&self) -> Result<String, String> {
        std::env::var(API_KEY_ENVIRONMENT)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "direct Last.fm API key is unavailable".to_owned())
    }
}

#[derive(Clone, Debug)]
pub struct DirectPrepared {
    relations_by_source: HashMap<String, Vec<DirectRelation>>,
    pub request_count: u64,
    pub cache_hits: u64,
    pub failure_count: u64,
    pending_writes: Vec<(FetchTask, FetchResponse)>,
}

#[derive(Clone, Debug)]
struct DirectRelation {
    channel: &'static str,
    score: f64,
    track: Option<SimilarTrack>,
    artist: Option<SimilarArtist>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
enum FetchTask {
    Track {
        key: String,
        artist: String,
        title: String,
        recording_mbid: Option<String>,
    },
    Artist {
        key: String,
        source_id: i64,
        artist: String,
        artist_mbid: Option<String>,
        existing: Option<ArtistObservationRecord>,
        #[serde(default)]
        lastmix_observation: bool,
        #[serde(default)]
        observed_at_ms: Option<i64>,
    },
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
enum FetchResponse {
    Track(ResponseEnvelope<SimilarTrack>),
    Artist(ResponseEnvelope<SimilarArtist>),
}

impl FetchTask {
    fn key(&self) -> &str {
        match self {
            Self::Track { key, .. } | Self::Artist { key, .. } => key,
        }
    }

    fn validators(&self) -> Option<Validators> {
        match self {
            Self::Track { .. } => None,
            Self::Artist { existing, .. } => existing.as_ref().map(|value| Validators {
                etag: value.etag.clone(),
                last_modified: value.last_modified.clone(),
            }),
        }
    }

    fn operation(&self) -> &'static str {
        match self {
            Self::Track { .. } => "track.getSimilar",
            Self::Artist { .. } => "artist.getSimilar",
        }
    }

    fn source(&self) -> Value {
        match self {
            Self::Track {
                artist,
                title,
                recording_mbid,
                ..
            } => serde_json::json!({
                "label": format!("{artist} - {title}"),
                "identity_kind": if recording_mbid.is_some() { "recording_mbid" } else { "track_name" },
                "mbid": recording_mbid,
                "artist": artist,
                "title": title,
            }),
            Self::Artist {
                artist,
                artist_mbid,
                ..
            } => serde_json::json!({
                "label": artist,
                "identity_kind": if artist_mbid.is_some() { "artist_mbid" } else { "artist_name" },
                "mbid": artist_mbid,
            }),
        }
    }

    fn sanitized_request(&self) -> Value {
        match self {
            Self::Track {
                artist,
                title,
                recording_mbid,
                ..
            } => serde_json::json!({
                "method": self.operation(), "artist": artist, "track": title,
                "mbid": recording_mbid, "limit": 25,
            }),
            Self::Artist {
                artist,
                artist_mbid,
                ..
            } => serde_json::json!({
                "method": self.operation(), "artist": artist,
                "mbid": artist_mbid, "limit": 25,
            }),
        }
    }

    fn fetch(
        &self,
        endpoint: &str,
        api_key: &str,
        deadline: Instant,
        artist_limit: ArtistLimit,
    ) -> Result<FetchResponse, LastFmError> {
        let timeout = remaining_duration(deadline)
            .map_err(|_| LastFmError::retryable("direct Last.fm prepare deadline exceeded"))?;
        let client = LastFmClient::new(endpoint, api_key, timeout)
            .map_err(|_| LastFmError::permanent("direct Last.fm configuration is invalid"))?;
        let validators = self.validators();
        match self {
            Self::Track {
                artist,
                title,
                recording_mbid,
                ..
            } => client
                .similar_tracks(
                    artist,
                    title,
                    recording_mbid.as_deref(),
                    validators.as_ref(),
                )
                .map(FetchResponse::Track),
            Self::Artist {
                artist,
                artist_mbid,
                ..
            } => client
                .similar_artists(
                    artist,
                    artist_mbid.as_deref(),
                    artist_limit,
                    validators.as_ref(),
                )
                .map(FetchResponse::Artist),
        }
    }
}

impl DirectPrepared {
    pub fn take_pending_writes(&mut self) -> Result<Value, String> {
        serde_json::to_value(std::mem::take(&mut self.pending_writes))
            .map_err(|error| format!("cannot encode pending Last.fm writes: {error}"))
    }
    pub fn prepare(
        options: &DirectOptions,
        anchors: &[Anchor],
    ) -> Result<(Self, Diagnostics), String> {
        Self::prepare_impl(options, anchors, false)
    }

    pub fn prepare_deferred(
        options: &DirectOptions,
        anchors: &[Anchor],
    ) -> Result<(Self, Diagnostics), String> {
        Self::prepare_impl(options, anchors, true)
    }

    fn prepare_impl(
        options: &DirectOptions,
        anchors: &[Anchor],
        defer_writes: bool,
    ) -> Result<(Self, Diagnostics), String> {
        let prepare_started = Instant::now();
        let api_key = options.api_key_from_environment()?;
        let now = unix_seconds() as i64;
        let deadline = Instant::now() + Duration::from_millis(options.request_deadline_ms);
        let mut store = GraphStore::open_at(&options.store_path, now)?;
        if let Some(path) = options.legacy_cache_path.as_deref() {
            let _ = crate::legacy_cache::migrate_legacy_cache(path, &mut store, now)?;
        }
        let mut cache_usage =
            crate::legacy_cache::CacheUsage::new(options.legacy_cache_path.as_deref());
        let _ = cache_usage.bytes(now)?;
        let mut track_queries = BTreeMap::<String, (String, String, Option<String>)>::new();
        let mut artist_queries = BTreeMap::<String, (String, Option<String>)>::new();
        for anchor in anchors {
            let track = &anchor.track;
            if let (Some(artist), Some(title)) = (track.artist.as_deref(), track.title.as_deref()) {
                track_queries
                    .entry(track_key(artist, title, track.recording_mbid.as_deref()))
                    .or_insert_with(|| {
                        (
                            artist.to_owned(),
                            title.to_owned(),
                            track.recording_mbid.clone(),
                        )
                    });
            }
            if let Some(artist) = track.artist.as_deref() {
                artist_queries
                    .entry(artist_key(
                        artist,
                        track.artist_mbids.first().map(String::as_str),
                    ))
                    .or_insert_with(|| (artist.to_owned(), track.artist_mbids.first().cloned()));
            }
        }

        let mut log_events = Vec::new();
        if wants_info(&options.diagnostic_level) {
            push_log_event(
                &mut log_events,
                "info",
                "lastfm_prepare_started",
                None,
                None,
                None,
                None,
                Some(serde_json::json!({
                    "source": "API Key",
                    "anchors": anchors.len(),
                    "track_lookups": track_queries.len(),
                    "artist_lookups": artist_queries.len(),
                })),
            );
        }
        let mut request_count = 0_u64;
        let mut cache_hits = 0_u64;
        let mut stale_offline = 0_u64;
        let mut missing = 0_u64;
        let mut persistence_failed = 0_u64;
        let mut tracks = HashMap::<String, Vec<SimilarTrack>>::new();
        let mut misses = Vec::new();
        for (key, (artist, title, mbid)) in &track_queries {
            let task = FetchTask::Track {
                key: key.clone(),
                artist: artist.clone(),
                title: title.clone(),
                recording_mbid: mbid.clone(),
            };
            let cached = options
                .legacy_cache_path
                .as_deref()
                .map(|path| crate::legacy_cache::cached_tracks(path, key, now))
                .transpose()?
                .flatten();
            if let Some(value) = cached {
                cache_hits += 1;
                let result_count = value.len();
                if wants_info(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "info",
                        "lastfm_lookup_completed",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("hit"),
                        Some(result_count),
                        None,
                    );
                }
                tracks.insert(key.clone(), value);
            } else if options.retrieval_policy == RetrievalPolicy::OfflineOnly {
                missing += 1;
            } else {
                if wants_info(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "info",
                        "lastfm_lookup_requested",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("miss"),
                        None,
                        None,
                    );
                }
                if wants_debug(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "debug",
                        "lastfm_request_json",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("miss"),
                        None,
                        Some(serde_json::json!({"request": task.sanitized_request()})),
                    );
                }
                misses.push(task);
            }
        }
        let mut artists = HashMap::<String, Vec<SimilarArtist>>::new();
        for (key, (artist, mbid)) in &artist_queries {
            let identity = ArtistIdentity {
                mbid: mbid.clone(),
                name: artist.clone(),
            };
            let source_id = if defer_writes {
                store.find_artist(&identity)?.unwrap_or(0)
            } else {
                store.resolve_or_create_artist(&identity, now)?
            };
            let existing = if source_id == 0 {
                None
            } else {
                store.artist_observation(source_id)?
            };
            let task = FetchTask::Artist {
                key: key.clone(),
                source_id,
                artist: artist.clone(),
                artist_mbid: mbid.clone(),
                existing: existing.clone(),
                lastmix_observation: false,
                observed_at_ms: None,
            };
            let complete = existing.as_ref().is_some_and(|value| {
                options
                    .artist_result_limit
                    .is_satisfied_by(value.requested_limit)
            });
            let fresh = existing.as_ref().is_some_and(|value| {
                artist_observation_is_fresh(
                    now,
                    value.validated_at,
                    value.expires_at,
                    if value.result_status == ObservationStatus::Empty {
                        options.empty_artist_refresh_days
                    } else {
                        options.artist_refresh_days
                    },
                )
            }) && complete;
            let use_stored = fresh
                || matches!(
                    options.retrieval_policy,
                    RetrievalPolicy::OfflinePreferred | RetrievalPolicy::OfflineOnly
                ) && existing.is_some();
            if use_stored {
                cache_hits += 1;
                if !fresh {
                    stale_offline += 1;
                }
                let value = stored_artists(
                    &store,
                    existing.as_ref().unwrap(),
                    options.artist_result_limit.value(),
                )?;
                let result_count = value.len();
                if wants_info(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "info",
                        "lastfm_lookup_completed",
                        Some(task.operation()),
                        Some(task.source()),
                        Some(if fresh { "hit" } else { "stale_offline" }),
                        Some(result_count),
                        None,
                    );
                }
                if wants_debug(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "debug",
                        "lastfm_response_json",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("hit"),
                        Some(result_count),
                        Some(serde_json::json!({"results": value})),
                    );
                }
                artists.insert(key.clone(), value);
                if !fresh && options.retrieval_policy == RetrievalPolicy::OfflinePreferred {
                    misses.push(task);
                }
            } else if options.retrieval_policy == RetrievalPolicy::OfflineOnly {
                missing += 1;
            } else {
                if wants_info(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "info",
                        "lastfm_lookup_requested",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("miss"),
                        None,
                        None,
                    );
                }
                if wants_debug(&options.diagnostic_level) {
                    push_log_event(
                        &mut log_events,
                        "debug",
                        "lastfm_request_json",
                        Some(task.operation()),
                        Some(task.source()),
                        Some("miss"),
                        None,
                        Some(serde_json::json!({"request": task.sanitized_request()})),
                    );
                }
                misses.push(task);
            }
        }

        let local_lookup_ms = prepare_started.elapsed().as_millis() as u64;
        let online_started = Instant::now();
        let FetchBatch {
            values,
            request_count: batch_request_count,
            failure_count: failed_requests,
            failures,
        } = fetch_concurrently(options, &api_key, deadline, misses);
        let online_fetch_ms = online_started.elapsed().as_millis() as u64;
        request_count += batch_request_count;
        let mut local_library: Option<Result<crate::library_membership::LocalLibrary, String>> =
            None;
        let mut pending_writes = Vec::new();
        for (task, response) in values {
            let key = task.key().to_owned();
            let result_count = match &response {
                FetchResponse::Track(value) => value.actual_result_count as usize,
                FetchResponse::Artist(value) => value.actual_result_count as usize,
            };
            if wants_info(&options.diagnostic_level) {
                push_log_event(
                    &mut log_events,
                    "info",
                    "lastfm_lookup_completed",
                    Some(task.operation()),
                    Some(task.source()),
                    Some("miss"),
                    Some(result_count),
                    None,
                );
            }
            if wants_debug(&options.diagnostic_level) {
                let debug_results = match &response {
                    FetchResponse::Track(value) => serde_json::json!(value.results),
                    FetchResponse::Artist(value) => serde_json::json!(value.results),
                };
                push_log_event(
                    &mut log_events,
                    "debug",
                    "lastfm_response_json",
                    Some(task.operation()),
                    Some(task.source()),
                    Some("miss"),
                    Some(result_count),
                    Some(serde_json::json!({"results": debug_results})),
                );
            }
            if defer_writes {
                pending_writes.push((task.clone(), response.clone()));
            }
            if !defer_writes && matches!(response, FetchResponse::Artist(_)) {
                if options.storage_scope == StorageScope::LocalArtistsOnly
                    && local_library.is_none()
                {
                    local_library = Some(
                        options
                            .library_db_path
                            .as_deref()
                            .ok_or_else(|| "Lyrion library database is unavailable".to_owned())
                            .and_then(|path| {
                                crate::library_membership::LocalLibrary::load(std::path::Path::new(
                                    path,
                                ))
                            }),
                    );
                }
                let may_persist = options.storage_scope != StorageScope::LocalArtistsOnly
                    || local_library.as_ref().is_some_and(Result::is_ok);
                if !may_persist {
                    persistence_failed += 1;
                } else {
                    let _budget = crate::storage_budget::BudgetLock::acquire(
                        std::path::Path::new(&options.store_path),
                    )?;
                    let queued = crate::deferred_queue::queued_bytes(std::path::Path::new(
                        &options.store_path,
                    ))?;
                    match persist_response(
                        &mut store,
                        &task,
                        &response,
                        now,
                        options.storage_scope,
                        local_library
                            .as_ref()
                            .and_then(|result| result.as_ref().ok()),
                        Some(
                            options
                                .budget_bytes
                                .saturating_sub(cache_usage.bytes(unix_seconds() as i64)?)
                                .saturating_sub(queued),
                        ),
                    ) {
                        Err(_) => persistence_failed += 1,
                        Ok(true) => {}
                        Ok(false) if wants_info(&options.diagnostic_level) => {
                            push_log_event(
                                &mut log_events,
                                "info",
                                "lastfm_persistence_skipped",
                                Some(task.operation()),
                                Some(task.source()),
                                Some("budget_exhausted"),
                                Some(result_count),
                                Some(serde_json::json!({"budget_bytes": options.budget_bytes})),
                            );
                        }
                        Ok(false) => {}
                    }
                }
            }
            match response {
                FetchResponse::Track(value) => {
                    if let Some(path) = options
                        .legacy_cache_path
                        .as_deref()
                        .filter(|_| !defer_writes)
                    {
                        let _budget = crate::storage_budget::BudgetLock::acquire(
                            std::path::Path::new(&options.store_path),
                        )?;
                        let queued = crate::deferred_queue::queued_bytes(std::path::Path::new(
                            &options.store_path,
                        ))?;
                        let graph_bytes = store.retained_lastfm_bytes()?;
                        match crate::legacy_cache::cache_tracks_with_budget(
                            path,
                            &key,
                            now,
                            &value.results,
                            options
                                .budget_bytes
                                .saturating_sub(graph_bytes)
                                .saturating_sub(queued),
                        ) {
                            Err(_) => persistence_failed += 1,
                            Ok(false) if wants_info(&options.diagnostic_level) => push_log_event(
                                &mut log_events,
                                "info",
                                "lastfm_persistence_skipped",
                                Some(task.operation()),
                                Some(task.source()),
                                Some("budget_exhausted"),
                                Some(result_count),
                                Some(serde_json::json!({"budget_bytes": options.budget_bytes})),
                            ),
                            _ => {}
                        }
                    }
                    tracks.insert(key, value.results);
                }
                FetchResponse::Artist(value) => {
                    if value.status == ResponseStatus::Modified {
                        artists.insert(key, value.results);
                    } else if let Some(existing) = task_artist_observation(&task) {
                        artists.insert(
                            key,
                            stored_artists(&store, existing, options.artist_result_limit.value())?,
                        );
                    }
                }
            }
        }
        for (task, error) in failures {
            push_log_event(
                &mut log_events,
                "warning",
                "lastfm_lookup_failed",
                Some(task.operation()),
                Some(task.source()),
                Some("miss"),
                None,
                Some(serde_json::json!({"error": error})),
            );
        }
        if !artist_queries.is_empty() {
            if let Some(library) = options.library_db_path.as_deref() {
                if let Ok(exe) = std::env::current_exe() {
                    let _ = std::process::Command::new(exe)
                        .arg("refresh-library-membership")
                        .arg(library)
                        .arg(&options.store_path)
                        .env_remove(API_KEY_ENVIRONMENT)
                        .stdin(std::process::Stdio::null())
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .spawn();
                }
            }
        }
        let mut relations_by_source = HashMap::new();
        for anchor in anchors {
            let mut relations = Vec::new();
            let track = &anchor.track;
            if let (Some(artist), Some(title)) = (track.artist.as_deref(), track.title.as_deref()) {
                if let Some(related) =
                    tracks.get(&track_key(artist, title, track.recording_mbid.as_deref()))
                {
                    relations.extend(related.iter().cloned().map(|track| DirectRelation {
                        channel: "lastfm_track",
                        score: track.score.unwrap_or(0.0),
                        track: Some(track),
                        artist: None,
                    }));
                }
            }
            if let Some(artist) = track.artist.as_deref() {
                if let Some(related) = artists.get(&artist_key(
                    artist,
                    track.artist_mbids.first().map(String::as_str),
                )) {
                    relations.extend(related.iter().cloned().map(|artist| DirectRelation {
                        channel: "lastfm_artist",
                        score: artist.score.unwrap_or(0.0),
                        track: None,
                        artist: Some(artist),
                    }));
                }
            }
            if !relations.is_empty() {
                relations_by_source.insert(anchor.anchor_id.clone(), relations);
            }
        }
        let prepared = Self {
            relations_by_source,
            request_count,
            cache_hits,
            failure_count: failed_requests,
            pending_writes,
        };
        let relation_count = prepared
            .relations_by_source
            .values()
            .map(Vec::len)
            .sum::<usize>();
        let failure_count = prepared.failure_count;
        let state = if persistence_failed > 0 {
            "persistence_failed"
        } else if failure_count == 0 && missing == 0 && stale_offline == 0 {
            "fresh"
        } else if stale_offline > 0 {
            "stale_offline"
        } else if missing > 0 {
            "missing"
        } else {
            "partial"
        };
        if wants_info(&options.diagnostic_level) {
            push_log_event(
                &mut log_events,
                "info",
                "lastfm_prepare_completed",
                None,
                None,
                None,
                Some(relation_count),
                Some(serde_json::json!({
                    "requests": request_count,
                    "cache_hits": cache_hits,
                    "failures": failure_count,
                    "relations": relation_count,
                })),
            );
        }
        if wants_info(&options.diagnostic_level) {
            push_log_event(
                &mut log_events,
                "info",
                "lastfm_prepare_timing",
                None,
                None,
                None,
                None,
                Some(serde_json::json!({
                    "local_lookup_ms": local_lookup_ms, "online_fetch_ms": online_fetch_ms,
                    "total_ms": prepare_started.elapsed().as_millis() as u64,
                    "cached": cache_hits, "stale_offline": stale_offline, "missing": missing,
                })),
            );
        }
        Ok((
            prepared,
            Diagnostics {
                state: Some(state.to_owned()),
                request_count,
                failure_count,
                details: Some(serde_json::json!({
                    "acquisition_mode": "direct", "cache_hits": cache_hits,
                    "source_anchors": anchors.len(), "relations": relation_count,
                    "failed_requests": failure_count,
                    "fresh": request_count,
                    "cached": cache_hits,
                    "stale_offline": stale_offline,
                    "missing": missing,
                    "persistence_failed": persistence_failed,
                    "durations_ms": {
                        "local_lookup": local_lookup_ms,
                        "online_fetch": online_fetch_ms,
                        "total": prepare_started.elapsed().as_millis() as u64,
                    },
                    "log_events_v1": log_events,
                })),
            },
        ))
    }

    pub fn signals(
        &self,
        context: &ScoreContext,
        candidates: &[Candidate],
    ) -> Vec<(String, String, f64)> {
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
        source_ids.sort_unstable();
        source_ids.dedup();
        let mut best = HashMap::<(String, String), f64>::new();
        for source_id in source_ids {
            for relation in self
                .relations_by_source
                .get(&source_id)
                .into_iter()
                .flatten()
            {
                for candidate in candidates {
                    if relation.matches(candidate) {
                        let key = (candidate.candidate_id.clone(), relation.channel.to_owned());
                        let entry = best.entry(key).or_insert(0.0);
                        *entry = entry.max(relation.score.clamp(0.0, 1.0));
                    }
                }
            }
        }
        let mut signals = best
            .into_iter()
            .map(|((candidate_id, channel), score)| (candidate_id, channel, score))
            .collect::<Vec<_>>();
        signals.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
        signals
    }
}

fn task_artist_observation(task: &FetchTask) -> Option<&ArtistObservationRecord> {
    match task {
        FetchTask::Artist { existing, .. } => existing.as_ref(),
        FetchTask::Track { .. } => None,
    }
}

fn stored_artists(
    store: &GraphStore,
    observation: &ArtistObservationRecord,
    limit: u32,
) -> Result<Vec<SimilarArtist>, String> {
    let take = if limit == 0 {
        usize::MAX
    } else {
        limit as usize
    };
    observation
        .edges
        .iter()
        .take(take)
        .map(|edge| {
            let target = store
                .artist(edge.target_artist_id)?
                .ok_or_else(|| "Last.fm artist edge target is missing".to_owned())?;
            Ok(SimilarArtist {
                name: target.canonical_name,
                mbid: target.mbid,
                score: edge.match_score,
            })
        })
        .collect()
}

pub fn persist_pending_writes(
    options: &DirectOptions,
    pending: Value,
) -> Result<Vec<Value>, String> {
    persist_pending_writes_inner(options, pending, false, 0, None)
}

/// Convert successful LastMix artist responses into detached graph writes.
/// Their cache age is unknown, so they cannot replace direct-API observations
/// or be treated as freshly validated.
pub fn lastmix_pending_writes(
    observations: &[Value],
    configured_limit: u32,
) -> Result<Value, String> {
    let mut writes = Vec::new();
    let limit = if configured_limit == 0 {
        25
    } else {
        configured_limit.min(25)
    };
    for observation in observations {
        let Some(artist) = observation
            .get("artist")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        else {
            continue;
        };
        let mbid = observation
            .get("artist_mbid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut results = Vec::new();
        if let Some(similar) = observation.get("similar").and_then(Value::as_array) {
            for item in similar.iter().take(limit as usize) {
                let Some(name) = item
                    .get("name")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                else {
                    continue;
                };
                let score = item
                    .get("score")
                    .and_then(|v| {
                        v.as_f64()
                            .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                    })
                    .filter(|v| v.is_finite() && (0.0..=1.0).contains(v));
                results.push(SimilarArtist {
                    name: name.to_owned(),
                    mbid: item
                        .get("mbid")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                    score,
                });
            }
        }
        let valid_empty = observation.get("valid_empty").and_then(Value::as_bool) == Some(true)
            && observation
                .get("similar")
                .and_then(Value::as_array)
                .is_some_and(|items| items.is_empty());
        if results.is_empty() && !valid_empty {
            continue;
        }
        let count = results.len() as u32;
        writes.push((
            FetchTask::Artist {
                key: artist_key(artist, mbid.as_deref()),
                source_id: 0,
                artist: artist.to_owned(),
                artist_mbid: mbid,
                existing: None,
                lastmix_observation: true,
                observed_at_ms: observation
                    .get("observed_at_ms")
                    .and_then(Value::as_i64)
                    .filter(|value| *value > 0)
                    .or_else(|| Some((unix_seconds() as i64).saturating_mul(1000))),
            },
            FetchResponse::Artist(ResponseEnvelope {
                status: ResponseStatus::Modified,
                results,
                requested_limit: limit,
                actual_result_count: count,
                headers: crate::lastfm_api::ResponseHeaders {
                    cache_control: Some("max-age=0".into()),
                    ..Default::default()
                },
            }),
        ));
    }
    serde_json::to_value(writes).map_err(|error| error.to_string())
}

fn persist_pending_writes_inner(
    options: &DirectOptions,
    pending: Value,
    budget_already_locked: bool,
    transferring_bytes: u64,
    shared_library: Option<&crate::library_membership::LocalLibrary>,
) -> Result<Vec<Value>, String> {
    let mut writes: Vec<(FetchTask, FetchResponse)> = serde_json::from_value(pending)
        .map_err(|error| format!("invalid pending Last.fm writes: {error}"))?;
    // Track caching does not need a library membership snapshot. Process tracks
    // first so a missing artist-membership database cannot discard them.
    writes.sort_by_key(|(_, response)| matches!(response, FetchResponse::Artist(_)));
    let now = unix_seconds() as i64;
    let mut store = GraphStore::open_at(&options.store_path, now)?;
    let mut cache = crate::legacy_cache::CacheUsage::new(options.legacy_cache_path.as_deref());
    let loaded_library = if options.storage_scope == StorageScope::LocalArtistsOnly
        && shared_library.is_none()
        && writes
            .iter()
            .any(|(_, response)| matches!(response, FetchResponse::Artist(_)))
    {
        options
            .library_db_path
            .as_deref()
            .ok_or_else(|| "Lyrion library database is unavailable".to_owned())
            .and_then(|path| {
                crate::library_membership::LocalLibrary::load(std::path::Path::new(path))
            })
            .map(Some)
    } else {
        Ok(None)
    };
    let library: Result<Option<&crate::library_membership::LocalLibrary>, String> =
        match shared_library {
            Some(value) => Ok(Some(value)),
            None => loaded_library
                .as_ref()
                .map(|value| value.as_ref())
                .map_err(Clone::clone),
        };
    let mut reports = Vec::new();
    for (mut task, response) in writes {
        match &response {
            FetchResponse::Artist(_) => {
                if let Err(error) = &library {
                    if budget_already_locked {
                        return Err(error.clone());
                    }
                    let item =
                        serde_json::to_value((&task, &response)).map_err(|e| e.to_string())?;
                    let stored = crate::deferred_queue::enqueue_artist(
                        std::path::Path::new(&options.store_path),
                        options.legacy_cache_path.as_deref(),
                        &item,
                        options.budget_bytes,
                        now,
                    )?;
                    if !stored {
                        return Err(
                            "Last.fm deferred artist result exceeded the configured storage limit"
                                .into(),
                        );
                    }
                    reports.push(serde_json::json!({"event":"artist_deferred", "artist": task.source()["label"]}));
                    continue;
                }
                let library = *library.as_ref().map_err(Clone::clone)?;
                if let (
                    Some(library),
                    FetchTask::Artist {
                        artist,
                        artist_mbid,
                        lastmix_observation: true,
                        ..
                    },
                ) = (library, &task)
                {
                    if library
                        .matching(&ArtistIdentity {
                            name: artist.clone(),
                            mbid: artist_mbid.clone(),
                        })
                        .is_none()
                    {
                        continue;
                    }
                }
                let _budget = if budget_already_locked {
                    None
                } else {
                    Some(crate::storage_budget::BudgetLock::acquire(
                        std::path::Path::new(&options.store_path),
                    )?)
                };
                let queued =
                    crate::deferred_queue::queued_bytes(std::path::Path::new(&options.store_path))?
                        .saturating_sub(transferring_bytes);
                if let FetchTask::Artist {
                    source_id,
                    artist,
                    artist_mbid,
                    existing,
                    lastmix_observation,
                    ..
                } = &mut task
                {
                    let identity = ArtistIdentity {
                        name: artist.clone(),
                        mbid: artist_mbid.clone(),
                    };
                    *source_id = if *lastmix_observation {
                        match store.find_artist(&identity)? {
                            Some(id) => id,
                            None => store.resolve_or_create_artist(&identity, now)?,
                        }
                    } else {
                        store.resolve_or_create_artist(&identity, now)?
                    };
                    *existing = store.artist_observation(*source_id)?;
                }
                if let (
                    FetchTask::Artist {
                        source_id,
                        artist,
                        artist_mbid,
                        key,
                        observed_at_ms,
                        lastmix_observation: true,
                        ..
                    },
                    FetchResponse::Artist(value),
                ) = (&task, &response)
                {
                    let mut edges = Vec::new();
                    for (index, target) in value.results.iter().enumerate() {
                        let identity = ArtistIdentity {
                            name: target.name.clone(),
                            mbid: target.mbid.clone(),
                        };
                        let resolved = match library {
                            Some(library) => match library.matching(&identity) {
                                Some(local) => local,
                                None => continue,
                            },
                            None => &identity,
                        };
                        let target_id = match store.find_artist(resolved)? {
                            Some(id) => id,
                            None => store.resolve_or_create_artist(resolved, now)?,
                        };
                        edges.push(LastMixEdgeWrite {
                            target_artist_id: target_id,
                            rank: index as u32 + 1,
                            match_score: target.score,
                            observed_name: target.name.clone(),
                            observed_mbid: target.mbid.clone(),
                        });
                    }
                    let rows = value
                        .results
                        .iter()
                        .enumerate()
                        .map(|(index, target)| {
                            (
                                target.mbid.as_deref().unwrap_or(""),
                                target.name.as_str(),
                                index as u32 + 1,
                                target.score,
                            )
                        })
                        .collect::<Vec<_>>();
                    let hash = canonical_artist_payload_hash("artist.getSimilar", key, &rows);
                    let remaining = options
                        .budget_bytes
                        .saturating_sub(cache.bytes(now)?)
                        .saturating_sub(queued);
                    let mut projection = observation_write(value, hash.clone(), now, now);
                    projection.acquisition_source = "lastmix".to_owned();
                    match store.replace_lastmix_observation_with_budget(
                        *source_id,
                        &LastMixObservationWrite {
                            source: ArtistIdentity {
                                name: artist.clone(),
                                mbid: artist_mbid.clone(),
                            },
                            observed_at_ms: observed_at_ms.unwrap_or(now.saturating_mul(1000)),
                            requested_limit: value.requested_limit,
                            payload_hash: hash,
                            projection,
                        },
                        &edges,
                        remaining,
                    )? {
                        None => continue,
                        Some(false) => {
                            return Err(
                                "Last.fm artist result exceeded the configured storage limit"
                                    .into(),
                            )
                        }
                        Some(true) => {
                            let stored = edges
                                .iter()
                                .map(|edge| edge.target_artist_id)
                                .collect::<std::collections::HashSet<_>>()
                                .len();
                            if library.is_some() {
                                reports.push(serde_json::json!({"artist":artist,"returned":value.results.len(),"stored":stored,"excluded_non_library":value.results.len().saturating_sub(edges.len())}));
                            } else {
                                reports.push(serde_json::json!({"event":"lastmix_artist_stored","artist":artist,"stored":stored}));
                            }
                            continue;
                        }
                    }
                }
                let stored = persist_response(
                    &mut store,
                    &task,
                    &response,
                    now,
                    options.storage_scope,
                    library,
                    Some(
                        options
                            .budget_bytes
                            .saturating_sub(cache.bytes(now)?)
                            .saturating_sub(queued),
                    ),
                )?;
                if !stored {
                    return Err(
                        "Last.fm artist result exceeded the configured storage limit".into(),
                    );
                }
                if let (
                    FetchTask::Artist {
                        source_id, artist, ..
                    },
                    Some(library),
                ) = (&task, library)
                {
                    if let FetchResponse::Artist(value) = &response {
                        if value.status == ResponseStatus::Modified {
                            let excluded = value
                                .results
                                .iter()
                                .filter(|target| {
                                    library
                                        .matching(&ArtistIdentity {
                                            name: target.name.clone(),
                                            mbid: target.mbid.clone(),
                                        })
                                        .is_none()
                                })
                                .count();
                            let count = store
                                .artist_observation(*source_id)?
                                .ok_or("persisted Last.fm artist observation is missing")?
                                .edges
                                .len();
                            reports.push(serde_json::json!({"artist":artist,"returned":value.results.len(),"stored":count,"excluded_non_library":excluded}));
                        }
                    }
                }
            }
            FetchResponse::Track(value) => {
                if let Some(path) = options.legacy_cache_path.as_deref() {
                    let _budget = crate::storage_budget::BudgetLock::acquire(
                        std::path::Path::new(&options.store_path),
                    )?;
                    let queued = crate::deferred_queue::queued_bytes(std::path::Path::new(
                        &options.store_path,
                    ))?;
                    let stored = crate::legacy_cache::cache_tracks_with_budget(
                        path,
                        task.key(),
                        now,
                        &value.results,
                        options
                            .budget_bytes
                            .saturating_sub(store.retained_lastfm_bytes()?)
                            .saturating_sub(queued),
                    )?;
                    if !stored {
                        return Err(
                            "Last.fm track cache exceeded the configured storage limit".into()
                        );
                    }
                }
            }
        }
    }
    Ok(reports)
}

/// Drain only after the host has resolved a currently usable library path.
/// A queued item remains durable on any validation or persistence failure.
pub fn drain_queued_artists(options: &DirectOptions) -> Result<Vec<Value>, String> {
    let graph = std::path::Path::new(&options.store_path);
    let library = if options.storage_scope == StorageScope::LocalArtistsOnly {
        let path = options
            .library_db_path
            .as_deref()
            .ok_or("Lyrion library database is unavailable")?;
        Some(crate::library_membership::LocalLibrary::load(
            std::path::Path::new(path),
        )?)
    } else {
        None
    };
    let mut reports = Vec::new();
    loop {
        let _budget = crate::storage_budget::BudgetLock::acquire(graph)?;
        let Some(path) = crate::deferred_queue::entries_locked(graph)?
            .into_iter()
            .next()
        else {
            break;
        };
        let (mut value, size) = crate::deferred_queue::read_entry_locked(&path)?;
        let limit = options.artist_result_limit.value();
        if limit != 0 && value[1]["Artist"]["status"] == "Modified" {
            if let Some(results) = value[1]["Artist"]["results"].as_array_mut() {
                results.truncate(limit as usize);
            }
            if let Some(previous) = value[1]["Artist"]["requested_limit"].as_u64() {
                if previous == 0 || previous > u64::from(limit) {
                    value[1]["Artist"]["requested_limit"] = serde_json::json!(limit);
                }
            }
        }
        let artist_name = value[0]["Artist"]["artist"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        let mut item_reports = persist_pending_writes_inner(
            options,
            serde_json::json!([value]),
            true,
            size,
            library.as_ref(),
        )?;
        std::fs::remove_file(&path)
            .map_err(|e| format!("cannot remove persisted Last.fm queue entry: {e}"))?;
        if item_reports.is_empty() {
            item_reports.push(serde_json::json!({"event":"artist_drained", "artist":artist_name}));
        }
        reports.append(&mut item_reports);
    }
    Ok(reports)
}

fn persist_response(
    store: &mut GraphStore,
    task: &FetchTask,
    response: &FetchResponse,
    now: i64,
    storage_scope: StorageScope,
    local_library: Option<&crate::library_membership::LocalLibrary>,
    budget_bytes: Option<u64>,
) -> Result<bool, String> {
    match (task, response) {
        (
            FetchTask::Artist {
                source_id,
                key,
                existing,
                lastmix_observation,
                ..
            },
            FetchResponse::Artist(response),
        ) => {
            let empty = if response.status == ResponseStatus::NotModified {
                existing
                    .as_ref()
                    .is_some_and(|value| value.result_status == ObservationStatus::Empty)
            } else {
                response.results.is_empty()
            };
            let class = if empty {
                FreshnessClass::ArtistEmpty
            } else {
                FreshnessClass::ArtistPositive
            };
            let expiry = expires_at(
                now,
                response.headers.cache_control.as_deref(),
                response.headers.expires.as_deref(),
                class,
            );
            if response.status == ResponseStatus::NotModified {
                store.revalidate_artist_observation(
                    *source_id,
                    &validation(response, None, now, expiry),
                )?;
                return Ok(true);
            }
            let hash_rows = response
                .results
                .iter()
                .enumerate()
                .map(|(index, target)| {
                    (
                        target.mbid.as_deref().unwrap_or(""),
                        target.name.as_str(),
                        index as u32 + 1,
                        target.score,
                    )
                })
                .collect::<Vec<_>>();
            let hash = canonical_artist_payload_hash("artist.getSimilar", key, &hash_rows);
            if storage_scope != StorageScope::LocalArtistsOnly
                && existing.as_ref().is_some_and(|value| {
                    value.payload_hash == hash
                        && value.acquisition_source
                            == if *lastmix_observation {
                                "lastmix"
                            } else {
                                "api_key"
                            }
                })
            {
                store.revalidate_artist_observation(
                    *source_id,
                    &validation(response, Some(response.requested_limit), now, expiry),
                )?;
                return Ok(true);
            }
            let mut edges = Vec::with_capacity(response.results.len());
            for (index, target) in response.results.iter().enumerate() {
                let identity = ArtistIdentity {
                    mbid: target.mbid.clone(),
                    name: target.name.clone(),
                };
                let target_id = match storage_scope {
                    StorageScope::AllReturnedArtists => {
                        store.resolve_or_create_artist(&identity, now)?
                    }
                    StorageScope::LocalArtistsOnly => {
                        if let Some(library) = local_library {
                            let Some(local_identity) = library.matching(&identity) else {
                                continue;
                            };
                            store.resolve_or_create_artist(local_identity, now)?
                        } else {
                            let Some(target_id) = store.find_artist(&identity)? else {
                                continue;
                            };
                            if !store.is_library_artist(target_id)? {
                                continue;
                            }
                            target_id
                        }
                    }
                };
                edges.push(ArtistEdgeWrite {
                    target_artist_id: target_id,
                    rank: index as u32 + 1,
                    match_score: target.score,
                });
            }
            let mut observation = observation_write(response, hash, now, expiry);
            if *lastmix_observation {
                observation.acquisition_source = "lastmix".to_owned();
            }
            if let Some(budget_bytes) = budget_bytes {
                store.replace_artist_observation_with_budget(
                    *source_id,
                    &observation,
                    &edges,
                    budget_bytes,
                )
            } else {
                store.replace_artist_observation(*source_id, &observation, &edges)?;
                Ok(true)
            }
        }
        (FetchTask::Track { .. }, FetchResponse::Track(_)) => Ok(true),
        _ => Err("Last.fm fetch task and response do not match".to_owned()),
    }
}

pub(crate) fn persist_artist_response(
    store: &mut GraphStore,
    source: &ArtistIdentity,
    response: &ResponseEnvelope<SimilarArtist>,
    now: i64,
    storage_scope: StorageScope,
    budget_bytes: u64,
) -> Result<Option<bool>, String> {
    let source_id = store.resolve_or_create_artist(source, now)?;
    let existing = store.artist_observation(source_id)?;
    let old_hash = existing.as_ref().map(|value| value.payload_hash.clone());
    let task = FetchTask::Artist {
        key: artist_key(&source.name, source.mbid.as_deref()),
        source_id,
        artist: source.name.clone(),
        artist_mbid: source.mbid.clone(),
        existing,
        lastmix_observation: false,
        observed_at_ms: None,
    };
    let stored = persist_response(
        store,
        &task,
        &FetchResponse::Artist(response.clone()),
        now,
        storage_scope,
        None,
        Some(budget_bytes),
    )?;
    if !stored {
        return Ok(None);
    }
    let new_hash = store
        .artist_observation(source_id)?
        .map(|value| value.payload_hash);
    Ok(Some(old_hash != new_hash))
}

fn validation<T>(
    response: &ResponseEnvelope<T>,
    requested_limit: Option<u32>,
    now: i64,
    expiry: i64,
) -> ObservationValidation {
    ObservationValidation {
        fetched_at: (response.status == ResponseStatus::Modified).then_some(now),
        validated_at: now,
        expires_at: expiry,
        etag: response.headers.etag.clone(),
        last_modified: response.headers.last_modified.clone(),
        requested_limit,
        actual_result_count: (response.status == ResponseStatus::Modified)
            .then_some(response.actual_result_count),
    }
}

fn observation_write<T>(
    response: &ResponseEnvelope<T>,
    hash: String,
    now: i64,
    expiry: i64,
) -> ArtistObservationWrite {
    ArtistObservationWrite {
        fetched_at: now,
        validated_at: now,
        changed_at: now,
        expires_at: expiry,
        etag: response.headers.etag.clone(),
        last_modified: response.headers.last_modified.clone(),
        payload_hash: hash,
        acquisition_source: "api_key".to_owned(),
        requested_limit: response.requested_limit,
        actual_result_count: response.actual_result_count,
        result_status: if response.actual_result_count == 0 {
            ObservationStatus::Empty
        } else {
            ObservationStatus::Positive
        },
    }
}

impl DirectRelation {
    fn matches(&self, candidate: &Candidate) -> bool {
        match (&self.track, &self.artist) {
            (Some(track), None) => {
                track.recording_mbid.as_deref().is_some_and(|mbid| {
                    candidate
                        .recording_mbid
                        .as_deref()
                        .is_some_and(|candidate_mbid| candidate_mbid.eq_ignore_ascii_case(mbid))
                }) || (normalize(candidate.artist.as_deref().unwrap_or_default())
                    == normalize(&track.artist)
                    && normalize(candidate.title.as_deref().unwrap_or_default())
                        == normalize(&track.title))
            }
            (None, Some(artist)) => {
                artist.mbid.as_deref().is_some_and(|mbid| {
                    candidate
                        .artist_mbids
                        .iter()
                        .any(|candidate_mbid| candidate_mbid.eq_ignore_ascii_case(mbid))
                }) || normalize(candidate.artist.as_deref().unwrap_or_default())
                    == normalize(&artist.name)
            }
            _ => false,
        }
    }
}

struct FetchBatch {
    values: Vec<(FetchTask, FetchResponse)>,
    request_count: u64,
    failure_count: u64,
    failures: Vec<(FetchTask, String)>,
}

fn fetch_concurrently(
    options: &DirectOptions,
    api_key: &str,
    deadline: Instant,
    tasks: Vec<FetchTask>,
) -> FetchBatch {
    if tasks.is_empty() {
        return FetchBatch {
            values: Vec::new(),
            request_count: 0,
            failure_count: 0,
            failures: Vec::new(),
        };
    }
    let worker_count = options.max_concurrent_requests.min(tasks.len());
    let queue = Arc::new(Mutex::new(VecDeque::from(tasks)));
    let results = Arc::new(Mutex::new(Vec::new()));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let request_count = Arc::new(AtomicU64::new(0));
    let failure_count = Arc::new(AtomicU64::new(0));
    thread::scope(|scope| {
        for _ in 0..worker_count {
            let queue = Arc::clone(&queue);
            let results = Arc::clone(&results);
            let request_count = Arc::clone(&request_count);
            let failure_count = Arc::clone(&failure_count);
            let failures = Arc::clone(&failures);
            let endpoint = options.api_endpoint.clone();
            scope.spawn(move || loop {
                let task = queue
                    .lock()
                    .expect("direct queue lock poisoned")
                    .pop_front();
                let Some(task) = task else { break };
                match fetch_with_retry(
                    &task,
                    &endpoint,
                    api_key,
                    deadline,
                    options.artist_result_limit,
                    &request_count,
                ) {
                    Ok(value) => results
                        .lock()
                        .expect("direct result lock poisoned")
                        .push((task, value)),
                    Err(error) => {
                        failure_count.fetch_add(1, Ordering::Relaxed);
                        failures
                            .lock()
                            .expect("direct failure lock poisoned")
                            .push((task, error));
                    }
                }
            });
        }
    });
    let mut results = std::mem::take(&mut *results.lock().expect("direct result lock poisoned"));
    results.sort_unstable_by(|left, right| left.0.key().cmp(right.0.key()));
    let mut failures = std::mem::take(&mut *failures.lock().expect("direct failure lock poisoned"));
    failures.sort_unstable_by(|left, right| left.0.key().cmp(right.0.key()));
    FetchBatch {
        values: results,
        request_count: request_count.load(Ordering::Relaxed),
        failure_count: failure_count.load(Ordering::Relaxed),
        failures,
    }
}

fn remaining_duration(deadline: Instant) -> Result<Duration, String> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| "direct Last.fm prepare deadline exceeded".to_owned())
}

fn fetch_with_retry(
    task: &FetchTask,
    endpoint: &str,
    api_key: &str,
    deadline: Instant,
    artist_limit: ArtistLimit,
    request_count: &AtomicU64,
) -> Result<FetchResponse, String> {
    for attempt in 0..=MAX_TRANSIENT_RETRIES {
        request_count.fetch_add(1, Ordering::Relaxed);
        match task.fetch(endpoint, api_key, deadline, artist_limit) {
            Ok(value) => return Ok(value),
            Err(error) if error.is_retryable() && attempt < MAX_TRANSIENT_RETRIES => {
                let delay = Duration::from_millis(RETRY_BACKOFF_MILLIS * u64::from(attempt + 1));
                let remaining = remaining_duration(deadline)?;
                thread::sleep(delay.min(remaining));
            }
            Err(error) => return Err(error.diagnostic()),
        }
    }
    Err("direct Last.fm request is temporarily unavailable".to_owned())
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn track_key(artist: &str, title: &str, mbid: Option<&str>) -> String {
    mbid.filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| format!("{}|{}", normalize(artist), normalize(title)))
}

fn artist_key(artist: &str, mbid: Option<&str>) -> String {
    mbid.filter(|value| !value.is_empty())
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| normalize(artist))
}

fn normalize(value: &str) -> String {
    value.trim().to_lowercase()
}

fn integer_option(
    object: &serde_json::Map<String, Value>,
    key: &str,
    minimum: u64,
    maximum: u64,
) -> Result<u64, String> {
    let value = object
        .get(key)
        .and_then(Value::as_u64)
        .filter(|value| *value >= minimum && *value <= maximum)
        .ok_or_else(|| format!("direct Last.fm option '{key}' is invalid"))?;
    Ok(value)
}

fn optional_refresh_days(
    object: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<u32>, String> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .filter(|value| *value > 0)
            .and_then(|value| u32::try_from(value).ok())
            .map(Some)
            .ok_or_else(|| format!("direct Last.fm option '{key}' is invalid")),
    }
}

#[cfg(test)]
mod log_tests {
    use super::*;

    #[test]
    fn local_only_compaction_removes_external_lastmix_edges_without_breaking_graph() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-local-compact-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options=DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let raw = serde_json::json!({"artist":"Source", "observed_at_ms":1000, "similar":[{"name":"Local","score":0.9},{"name":"External","score":0.8}]});
        persist_pending_writes(&options, lastmix_pending_writes(&[raw], 25).unwrap()).unwrap();
        let mut store = GraphStore::open(&path).unwrap();
        let source = store
            .find_artist(&ArtistIdentity {
                name: "Source".into(),
                mbid: None,
            })
            .unwrap()
            .unwrap();
        let local = store
            .find_artist(&ArtistIdentity {
                name: "Local".into(),
                mbid: None,
            })
            .unwrap()
            .unwrap();
        store
            .replace_library_membership("snapshot", "library", 1, &[source, local])
            .unwrap();
        store.checkpoint_and_compact(0, true).unwrap();
        assert!(store
            .find_artist(&ArtistIdentity {
                name: "External".into(),
                mbid: None
            })
            .unwrap()
            .is_none());
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let name: String = db
            .query_row("SELECT observed_name FROM lastmix_artist_edges", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(name, "Local");
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn compaction_trims_lastmix_archive_and_recalculates_budget() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-compact-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options=DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let raw = serde_json::json!({"artist":"Source", "observed_at_ms":1000, "similar":[{"name":"One","score":0.9},{"name":"Two","score":0.8}]});
        persist_pending_writes(&options, lastmix_pending_writes(&[raw], 25).unwrap()).unwrap();
        let mut store = GraphStore::open(&path).unwrap();
        let before = store.retained_lastfm_bytes().unwrap();
        store.checkpoint_and_compact(1, false).unwrap();
        let after = store.retained_lastfm_bytes().unwrap();
        assert!(after < before);
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM lastmix_artist_edges", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(count, 1);
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn deferred_lastmix_write_preserves_receipt_time_and_provenance_after_scan() {
        let dir = std::env::temp_dir().join(format!(
            "lastmix-deferred-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let graph = dir.join("graph.sqlite");
        let library = dir.join("library.sqlite");
        let mut options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":graph,
            "storage_scope":"local_artists_only", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let raw = serde_json::json!({"artist":"Source", "artist_mbid":"source", "observed_at_ms":1234567890000_i64,
            "similar":[{"name":"Target", "mbid":"target", "score":0.8}]});
        let reports =
            persist_pending_writes(&options, lastmix_pending_writes(&[raw], 25).unwrap()).unwrap();
        assert_eq!(reports[0]["event"], "artist_deferred");
        let db = rusqlite::Connection::open(&library).unwrap();
        db.execute_batch("CREATE TABLE contributors(id INTEGER PRIMARY KEY,name TEXT,musicbrainz_id TEXT); CREATE TABLE tracks(id INTEGER PRIMARY KEY,remote INTEGER); CREATE TABLE contributor_track(contributor INTEGER,track INTEGER); INSERT INTO tracks VALUES(1,0); INSERT INTO contributors VALUES(1,'Source','source'),(2,'Target','target'); INSERT INTO contributor_track VALUES(1,1),(2,1);").unwrap();
        drop(db);
        options.library_db_path = Some(library.to_string_lossy().into_owned());
        drain_queued_artists(&options).unwrap();
        let db = rusqlite::Connection::open(&graph).unwrap();
        let (origin, at): (String, i64) = db
            .query_row(
                "SELECT acquisition_source,observed_at_ms FROM lastmix_artist_observations",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((origin.as_str(), at), ("lastmix", 1234567890000));
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn lastmix_budget_counts_the_larger_original_payload_when_canonical_name_differs() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-accounting-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let store = GraphStore::open(&path).unwrap();
        store
            .resolve_or_create_artist(
                &ArtistIdentity {
                    name: "X".into(),
                    mbid: Some("same-id".into()),
                },
                1,
            )
            .unwrap();
        drop(store);
        let raw = serde_json::json!({"artist":"Source", "observed_at_ms":1234,
            "similar":[{"name":"An exceptionally long name returned by LastMix", "mbid":"same-id", "score":0.9}]});
        persist_pending_writes(&options, lastmix_pending_writes(&[raw], 25).unwrap()).unwrap();
        let store = GraphStore::open(&path).unwrap();
        let total = store.retained_lastfm_bytes().unwrap();
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let source_size: i64 = db
            .query_row(
                "SELECT retained_payload_bytes FROM lastmix_artist_observations",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            total >= source_size as u64,
            "retained usage must include the complete original LastMix payload"
        );
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lastmix_replacement_with_same_data_size_does_not_temporarily_double_budget() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-budget-replace-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let input =
            |name| serde_json::json!({"artist":"Source", "similar":[{"name":name,"score":0.8}]});
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[input("First")], 25).unwrap(),
        )
        .unwrap();
        options.budget_bytes = GraphStore::open(&path)
            .unwrap()
            .retained_lastfm_bytes()
            .unwrap();
        assert!(persist_pending_writes(
            &options,
            lastmix_pending_writes(&[input("Other")], 25).unwrap()
        )
        .is_ok());
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lastmix_budget_rejection_keeps_both_prior_views() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-budget-rollback-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let input =
            |name| serde_json::json!({"artist":"Source", "similar":[{"name":name,"score":0.8}]});
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[input("First")], 25).unwrap(),
        )
        .unwrap();
        let store = GraphStore::open(&path).unwrap();
        let id = store
            .find_artist(&ArtistIdentity {
                name: "Source".into(),
                mbid: None,
            })
            .unwrap()
            .unwrap();
        let before = store.artist_observation(id).unwrap().unwrap();
        options.budget_bytes = store.retained_lastfm_bytes().unwrap();
        drop(store);
        assert!(persist_pending_writes(
            &options,
            lastmix_pending_writes(&[input("A much longer artist name than the original")], 25)
                .unwrap()
        )
        .is_err());
        let store = GraphStore::open(&path).unwrap();
        assert_eq!(store.artist_observation(id).unwrap().unwrap(), before);
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let name: String = db
            .query_row(
                "SELECT observed_name FROM lastmix_artist_edges WHERE source_artist_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(name, "First");
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn bounded_lastmix_preserves_complete_direct_observation_and_keeps_separate_provenance() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-wide-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let mut store = GraphStore::open(&path).unwrap();
        let source = store
            .resolve_or_create_artist(
                &ArtistIdentity {
                    name: "Source".into(),
                    mbid: Some("source-id".into()),
                },
                10,
            )
            .unwrap();
        let mut edges = Vec::new();
        for i in 1..=50 {
            let id = store
                .resolve_or_create_artist(
                    &ArtistIdentity {
                        name: format!("API {i}"),
                        mbid: Some(format!("api-{i}")),
                    },
                    10,
                )
                .unwrap();
            edges.push(ArtistEdgeWrite {
                target_artist_id: id,
                rank: i,
                match_score: Some(0.7),
            });
        }
        let original = ArtistObservationWrite {
            fetched_at: 20,
            validated_at: 30,
            changed_at: 20,
            expires_at: 100,
            etag: Some("etag".into()),
            last_modified: None,
            payload_hash: "api-hash".into(),
            acquisition_source: "api_key".into(),
            requested_limit: 50,
            actual_result_count: 50,
            result_status: ObservationStatus::Positive,
        };
        store
            .replace_artist_observation(source, &original, &edges)
            .unwrap();
        let before = store.artist_observation(source).unwrap().unwrap();
        drop(store);
        let lastmix = serde_json::json!({"artist":"Source", "artist_mbid":"source-id", "observed_at_ms":1234567890000_i64,
            "similar":[{"name":"LastMix only", "mbid":"lastmix-id", "score":0.9}]});
        persist_pending_writes(&options, lastmix_pending_writes(&[lastmix], 25).unwrap()).unwrap();
        let store = GraphStore::open(&path).unwrap();
        assert_eq!(
            store.artist_observation(source).unwrap().unwrap(),
            before,
            "bounded LastMix result must not shorten or revalidate direct API data"
        );
        assert_eq!(before.edges.len(), 50);
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let (origin, observed, count): (String,i64,i64) = db.query_row("SELECT acquisition_source, observed_at_ms, (SELECT count(*) FROM lastmix_artist_edges WHERE source_artist_id=?1) FROM lastmix_artist_observations WHERE source_artist_id=?1", [source], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(
            (origin.as_str(), observed, count),
            ("lastmix", 1234567890000, 1)
        );
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn late_older_lastmix_write_cannot_replace_newer_observation() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-order-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let observation = |when, target| serde_json::json!({"artist":"Source", "observed_at_ms":when, "similar":[{"name":target,"score":0.8}]});
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[observation(2000, "New")], 25).unwrap(),
        )
        .unwrap();
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[observation(1000, "Old")], 25).unwrap(),
        )
        .unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        let (at, name): (i64,String) = db.query_row("SELECT o.observed_at_ms, e.observed_name FROM lastmix_artist_observations o JOIN lastmix_artist_edges e USING (source_artist_id)", [], |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
        assert_eq!((at, name.as_str()), (2000, "New"));
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lastmix_preserves_each_returned_rank_and_original_target_identity() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-aliases-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let raw = serde_json::json!({"artist":"Source", "artist_mbid":"source", "observed_at_ms":1234,
            "similar":[{"name":"Name A","mbid":"same-id","score":0.9},{"name":"Name B","mbid":"same-id","score":0.8}]});
        persist_pending_writes(&options, lastmix_pending_writes(&[raw], 25).unwrap()).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        let mut query = db.prepare("SELECT rank, observed_name, observed_mbid, match_score FROM lastmix_artist_edges ORDER BY rank").unwrap();
        let rows = query
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, f64>(3)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (1, "Name A".into(), "same-id".into(), 0.9),
                (2, "Name B".into(), "same-id".into(), 0.8)
            ]
        );
        drop(query);
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn identical_direct_response_changes_provenance_without_erasing_lastmix_observation() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-same-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let raw = serde_json::json!({"artist":"Source", "observed_at_ms":1000, "similar":[{"name":"Target","score":0.8}]});
        let pending = lastmix_pending_writes(&[raw], 25).unwrap();
        persist_pending_writes(&options, pending.clone()).unwrap();
        let mut direct = pending;
        direct[0][0]["Artist"]["lastmix_observation"] = serde_json::json!(false);
        direct[0][1]["Artist"]["headers"]["cache_control"] = serde_json::json!("max-age=3600");
        persist_pending_writes(&options, direct).unwrap();
        let store = GraphStore::open(&path).unwrap();
        let source = store
            .find_artist(&ArtistIdentity {
                name: "Source".into(),
                mbid: None,
            })
            .unwrap()
            .unwrap();
        let record = store.artist_observation(source).unwrap().unwrap();
        assert_eq!(record.acquisition_source, "api_key");
        assert!(record.expires_at > record.validated_at);
        drop(store);
        let db = rusqlite::Connection::open(&path).unwrap();
        let timestamp: i64 = db
            .query_row(
                "SELECT observed_at_ms FROM lastmix_artist_observations WHERE source_artist_id=?1",
                [source],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(timestamp, 1000);
        drop(db);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lastmix_local_only_never_stores_a_non_library_source() {
        let dir = std::env::temp_dir().join(format!(
            "lastmix-local-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let library = dir.join("library.sqlite");
        let graph = dir.join("graph.sqlite");
        let db = rusqlite::Connection::open(&library).unwrap();
        db.execute_batch("CREATE TABLE contributors(id INTEGER PRIMARY KEY,name TEXT,musicbrainz_id TEXT); CREATE TABLE tracks(id INTEGER PRIMARY KEY,remote INTEGER); CREATE TABLE contributor_track(contributor INTEGER,track INTEGER); INSERT INTO tracks VALUES(1,0); INSERT INTO contributors VALUES(1,'Local','local-id'); INSERT INTO contributor_track VALUES(1,1);").unwrap();
        drop(db);
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":graph,
            "library_db_path":library,"storage_scope":"local_artists_only", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let writes = lastmix_pending_writes(
            &[
                serde_json::json!({"artist":"External", "artist_mbid":"external-id",
            "similar":[{"name":"Local","mbid":"local-id","score":0.7}]}),
            ],
            25,
        )
        .unwrap();
        persist_pending_writes(&options, writes).unwrap();
        let store = GraphStore::open(&graph).unwrap();
        assert!(store
            .find_artist(&ArtistIdentity {
                name: "External".into(),
                mbid: Some("external-id".into())
            })
            .unwrap()
            .is_none());
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn lastmix_respects_the_configured_result_limit() {
        let observations = [serde_json::json!({"artist":"Source", "similar":[
            {"name":"First","score":0.9}, {"name":"Second","score":0.8}, {"name":"Third","score":0.7}
        ]})];
        let limited = lastmix_pending_writes(&observations, 2).unwrap();
        assert_eq!(limited[0][1]["Artist"]["requested_limit"], 2);
        assert_eq!(
            limited[0][1]["Artist"]["results"].as_array().unwrap().len(),
            2
        );
        let unlimited = lastmix_pending_writes(&observations, 0).unwrap();
        assert_eq!(unlimited[0][1]["Artist"]["requested_limit"], 25);
        assert_eq!(
            unlimited[0][1]["Artist"]["results"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn lastmix_respects_the_retained_data_budget() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-budget-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "budget_bytes":1, "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let writes = lastmix_pending_writes(
            &[serde_json::json!({"artist":"Source", "similar":[{"name":"Related","score":0.7}]})],
            25,
        )
        .unwrap();
        assert!(persist_pending_writes(&options, writes)
            .unwrap_err()
            .contains("exceeded the configured storage limit"));
        let store = GraphStore::open(&path).unwrap();
        assert_eq!(store.retained_lastfm_bytes().unwrap(), 0);
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn lastmix_updates_its_own_observations_but_preserves_direct_data() {
        let path = std::env::temp_dir().join(format!(
            "lastmix-observation-{}-{}.sqlite",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let options = DirectOptions::from_prepare_options(&serde_json::json!({"acquisition_mode":"direct", "store_path":path,
            "storage_scope":"all_returned_artists", "request_deadline_ms":100, "max_concurrent_requests":1})).unwrap();
        let observation = |target: &str| {
            serde_json::json!({"artist":"Source", "artist_mbid":"source-mbid",
            "similar":[{"name":target, "mbid":target, "score":"0.8"}]})
        };
        let writes = lastmix_pending_writes(&[observation("First")], 25).unwrap();
        persist_pending_writes(&options, writes).unwrap();
        let graph = GraphStore::open_at(&path, 0).unwrap();
        let id = graph
            .find_artist(&ArtistIdentity {
                name: "Source".into(),
                mbid: Some("source-mbid".into()),
            })
            .unwrap()
            .unwrap();
        let first = graph.artist_observation(id).unwrap().unwrap();
        assert_eq!(first.edges.len(), 1);
        assert_eq!(first.edges[0].match_score, Some(0.8));
        assert_eq!(first.requested_limit, 25);
        assert_eq!(first.acquisition_source, "lastmix");
        assert_eq!(
            first.expires_at, first.validated_at,
            "unknown LastMix cache age must not be treated as fresh"
        );
        drop(graph);
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[observation("Replacement")], 25).unwrap(),
        )
        .unwrap();
        let graph = GraphStore::open_at(&path, 0).unwrap();
        let updated = graph.artist_observation(id).unwrap().unwrap();
        assert_ne!(
            updated.payload_hash, first.payload_hash,
            "a later LastMix response updates its own observation"
        );
        drop(graph);
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "UPDATE artist_queries SET acquisition_source = 'api_key' WHERE source_artist_id = ?1",
            [id],
        )
        .unwrap();
        drop(db);
        persist_pending_writes(
            &options,
            lastmix_pending_writes(&[observation("Third")], 25).unwrap(),
        )
        .unwrap();
        let graph = GraphStore::open_at(&path, 0).unwrap();
        let preserved = graph.artist_observation(id).unwrap().unwrap();
        assert_eq!(
            preserved.payload_hash, updated.payload_hash,
            "LastMix must not replace an API-key observation of unknown age"
        );
        assert_eq!(preserved.acquisition_source, "api_key");
        let db = rusqlite::Connection::open(&path).unwrap();
        let (source, observed_at, limit): (String, i64, u32) = db.query_row(
            "SELECT acquisition_source, observed_at_ms, requested_limit FROM lastmix_artist_observations WHERE source_artist_id=?1",
            [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        assert_eq!(source, "lastmix");
        assert!(observed_at > 0);
        assert_eq!(limit, 25);
        let target: String = db.query_row("SELECT a.canonical_name FROM lastmix_artist_edges e JOIN artists a ON a.artist_id=e.target_artist_id WHERE e.source_artist_id=?1", [id], |row| row.get(0)).unwrap();
        assert_eq!(target, "Third");
        drop(db);
        assert_eq!(
            lastmix_pending_writes(&[serde_json::json!({"artist":"Source", "similar":[]})], 25)
                .unwrap(),
            serde_json::json!([])
        );
        assert_eq!(
            lastmix_pending_writes(
                &[serde_json::json!({"artist":"Source", "similar":[], "valid_empty":true})],
                25
            )
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
            1,
            "a validated negative result must be retained for its retry interval"
        );
        drop(graph);
        let empty = serde_json::json!({"artist":"Source", "artist_mbid":"source-mbid", "similar":[],
            "valid_empty":true, "observed_at_ms": (unix_seconds() as i64 + 10) * 1000});
        persist_pending_writes(&options, lastmix_pending_writes(&[empty], 25).unwrap()).unwrap();
        let graph = GraphStore::open(&path).unwrap();
        let cached_empty = graph.lastmix_observation(id).unwrap().unwrap();
        assert_eq!(cached_empty.result_status, Some(ObservationStatus::Empty));
        assert!(cached_empty.edges.is_empty());
        assert_eq!(
            graph.artist_observation(id).unwrap().unwrap().payload_hash,
            updated.payload_hash,
            "a LastMix negative result cannot replace the independent direct API result"
        );
        drop(graph);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn warning_survives_when_info_events_fill_the_diagnostic_budget() {
        let mut events = Vec::new();
        for _ in 0..MAX_LOG_EVENTS {
            push_log_event(&mut events, "info", "routine", None, None, None, None, None);
        }
        push_log_event(
            &mut events,
            "warning",
            "failure",
            None,
            None,
            None,
            None,
            None,
        );
        assert_eq!(events.len(), MAX_LOG_EVENTS);
        assert!(events.iter().any(|event| event["event"] == "failure"));
    }
}
