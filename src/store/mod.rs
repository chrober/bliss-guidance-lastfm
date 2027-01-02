// SPDX-License-Identifier: GPL-3.0-only

mod identity;
mod repository;
mod schema;

pub use schema::SCHEMA_VERSION;

pub use identity::{normalize_name, ArtistIdentity};
pub use repository::{
    ArtistEdgeRecord, ArtistEdgeWrite, ArtistObservationRecord, ArtistObservationWrite,
    ArtistRecord, GraphStatistics, GraphStore, LastMixEdgeWrite, LastMixObservationRecord,
    LastMixObservationWrite, LegacyArtistObservation, LegacyArtistTarget, LegacyGraphImport,
    ObservationStatus, ObservationValidation,
};
