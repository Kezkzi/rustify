//! Self-contained background player service: context/queue/shuffle/repeat state,
//! audio fetching/caching/decoding and output. UI layers only send commands and
//! read immutable snapshots.

mod ab_repeat;
mod loader;
mod preview;
pub use ab_repeat::{AbRepeat, AbRepeatAction, MIN_AB_GAP_MS};

use loader::{Load, Loaded, Loader};
use rustify_audio::{DecodedAudio, Player as AudioOutput, StreamDecoder};
pub use rustify_audio::{EQ_BANDS, EQ_FREQUENCIES, EQ_MAX_DB};
pub use rustify_audio::{Blend, Curve, CurvePoint, EqBlend, FilterBlend, VolumeBlend};
pub use rustify_audio::{eq::{EqConfig, EqEffect, EqShared, BASIC, PRO_FREQ}, Spectrum};
use rustify_core::catalog::{self, Track};
use rustify_core::{ApiClient, AudioCache, AuthSession, SpClient, SpotifyError};

/// How many consecutive license-restricted tracks auto-advance may skip before
/// stopping with the last error.
const MAX_AUTO_SKIPS: u8 = 8;

/// Stall watchdog: position frozen this long while playing shows buffering,
/// and this long triggers a reopen of the stream. The engine ticks every
/// 25 ms, so both are far above tick or position-reporting granularity.
const STALL_BUFFERING_AFTER: Duration = Duration::from_secs(2);
const STALL_RECOVER_AFTER: Duration = Duration::from_secs(6);
/// Longest a track load may take to become playable before it is treated as
/// a failed download instead of a spinner that never ends. Commands stay
/// responsive throughout; this only bounds the wait itself.
const LOAD_TIMEOUT: Duration = Duration::from_secs(45);
/// Stream failures (stalls, broken downloads, decode errors) inside this
/// window share one budget: retry the track twice, then auto-skip, and stop
/// after MAX_AUTO_SKIPS failures so a dead network cannot skip the queue.
const STREAM_FAILURE_WINDOW: Duration = Duration::from_secs(300);
const MAX_STREAM_RETRIES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StallAction {
    None,
    /// Show buffering; playback may still recover on its own.
    Buffering,
    /// Reopen the stream at the frozen position.
    Recover,
}

/// Pure watchdog decision, kept apart from the engine loop for testing.
/// `frozen_for` is how long the position has not moved. Paused, loading,
/// mixing (blend handover) and not-yet-advanced playback never count: a
/// track that has not started moving yet is buffering by definition, and
/// the load deadline covers it.
fn stall_action(
    playing: bool,
    paused: bool,
    loading: bool,
    mixing: bool,
    advanced: bool,
    frozen_for: Duration,
) -> StallAction {
    if !playing || paused || loading || mixing || !advanced {
        return StallAction::None;
    }
    if frozen_for >= STALL_RECOVER_AFTER {
        StallAction::Recover
    } else if frozen_for >= STALL_BUFFERING_AFTER {
        StallAction::Buffering
    } else {
        StallAction::None
    }
}

/// How long before a blend the next song is fetched, and how long before its decoder starts.
const BLEND_FETCH_MS: u64 = 20_000;
const BLEND_OPEN_MS: u64 = 8_000;

/// What mixers show next to the volume of the stream.
fn stream_title(track: &Track) -> String {
    match track.artist_names.as_str() {
        "" => track.title.clone(),
        artists => format!("{artists} - {}", track.title),
    }
}

fn license_restricted(err: &SpotifyError) -> bool {
    matches!(err, SpotifyError::Status { status, .. } if *status == 403)
}

/// Typical tracks are decoded from memory so disk contention cannot stall the
/// playback worker; long files above the limit stay file-backed.
const CACHE_MEMORY_LIMIT: u64 = 64 * 1024 * 1024;

fn cached_decoder(mut file: std::fs::File) -> Result<StreamDecoder, String> {
    use std::io::{Read, Seek, SeekFrom};
    let len = file.metadata().map(|m| m.len()).unwrap_or(u64::MAX);
    if len <= CACHE_MEMORY_LIMIT {
        let mut bytes = Vec::with_capacity(len as usize);
        if file.read_to_end(&mut bytes).is_ok() {
            return StreamDecoder::audio(Arc::new(bytes));
        }
        if file.seek(SeekFrom::Start(0)).is_err() {
            return Err("audio cache seek failed".into());
        }
    }
    StreamDecoder::cached(file)
}

fn relinked_uris() -> &'static Mutex<HashMap<String, String>> {
    static CACHE: std::sync::OnceLock<Mutex<HashMap<String, String>>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn known_relink(uri: &str) -> Option<String> {
    relinked_uris().lock().ok()?.get(uri).cloned()
}

async fn resolve_track_uri(sp: &SpClient, uri: &str) -> String {
    if !uri.starts_with("spotify:track:") {
        return uri.to_string();
    }
    if let Some(resolved) = known_relink(uri) {
        return resolved;
    }
    let resolved = sp.resolved_track_uri(uri).await;
    if let Some(resolved) = resolved {
        if let Ok(mut guard) = relinked_uris().lock() {
            guard.insert(uri.to_string(), resolved.clone());
            guard.insert(resolved.clone(), resolved.clone());
        }
        return resolved;
    }
    uri.to_string()
}
use std::collections::{HashMap, HashSet};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepeatMode {
    Off,
    Context,
    Track,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpcomingSource {
    /// Index in the user queue (`play next` / `add to queue`).
    UserQueue(usize),
    /// Index in the active playback context.
    Context(usize),
    /// Index in the autoplay continuation appended after the context.
    Autoplay(usize),
}

#[derive(Clone, Debug)]
pub struct UpcomingItem {
    pub source: UpcomingSource,
    pub track: Track,
}

#[derive(Clone)]
pub struct PlayerState {
    pub now_playing: Option<Track>,
    pub context_uri: String,
    pub context_label: String,
    pub context_len: usize,
    pub context_revision: u64,
    pub context_index: usize,
    pub shuffle: bool,
    pub repeat: RepeatMode,
    pub auto_advance: bool,
    pub audio_loading: bool,
    pub playing: bool,
    pub paused: bool,
    /// Two songs sound, one going over into the other.
    pub mixing: bool,
    /// Once the bar shows B, A is still audible and its transition is editable.
    pub mixing_from: Option<(String, Blend)>,
    /// Progress of a temporary editor audition, independent of the queue and seek bar.
    pub mix_preview: Option<f32>,
    pub position_ms: u64,
    /// Changes on every track start, even for two occurrences of the same URI.
    pub playback_generation: u64,
    pub ab_repeat: AbRepeat,
    /// The current output supports the existing seek path.
    pub ab_repeat_available: bool,
    pub duration_ms: u64,
    pub volume: f32,
    pub finished_serial: u64,
    /// Manual Next reached the end without a playable continuation.
    pub empty_next_serial: u64,
    pub error_serial: u64,
    pub error: Option<String>,
    pub format_label: String,
    /// Audio format number of the stream that is playing, when known.
    pub stream_format: Option<u32>,
    /// Sample rate in Hz of the stream that is playing, or 0 when unknown.
    pub sample_rate: u32,
    /// What the last track was played through. Empty before the first one.
    pub audio_backend: &'static str,
    pub dj_level: f32,
    pub upcoming: Arc<Vec<UpcomingItem>>,
}

impl Default for PlayerState {
    fn default() -> Self {
        Self {
            now_playing: None,
            context_uri: String::new(),
            context_label: String::new(),
            context_len: 0,
            context_revision: 0,
            context_index: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            auto_advance: true,
            audio_loading: false,
            playing: false,
            paused: false,
            mixing: false,
            mixing_from: None,
            mix_preview: None,
            position_ms: 0,
            playback_generation: 0,
            ab_repeat: AbRepeat::Off,
            ab_repeat_available: false,
            duration_ms: 0,
            volume: 0.8,
            finished_serial: 0,
            empty_next_serial: 0,
            error_serial: 0,
            error: None,
            format_label: String::new(),
            stream_format: None,
            sample_rate: 0,
            audio_backend: "",
            dj_level: 0.,
            upcoming: Arc::new(Vec::new()),
        }
    }
}

impl PlayerState {
    pub fn is_playing(&self) -> bool {
        self.playing && !self.paused && self.now_playing.is_some()
    }

    fn ab_output_available(&self, duration_ms: u64) -> bool {
        duration_ms >= MIN_AB_GAP_MS && self.now_playing.as_ref().is_some_and(|t| t.narration.is_none())
    }

    pub fn is_context_active(&self, uri: &str) -> bool {
        self.context_uri == uri && self.now_playing.is_some()
    }
}

/// Commands accepted by the player service.
pub enum PlayerCommand {
    PlayContext {
        label: String,
        uri: String,
        tracks: Vec<Track>,
        start: usize,
    },
    PlayTrack(Track),
    Prefetch(String),
    TogglePause,
    SetPaused(bool),
    /// Loads the current track again for the streaming quality selected now.
    ReloadAudio,
    Transfer {
        label: String,
        uri: String,
        tracks: Vec<Track>,
        index: usize,
        position_ms: u64,
        paused: bool,
    },
    Next,
    Previous,
    SeekMs(u64),
    SetAbRepeat { generation: u64, action: AbRepeatAction },
    SetVolume(f32),
    SetEqualizer {
        enabled: bool,
        gains: [f32; EQ_BANDS],
    },
    ToggleShuffle,
    SetShuffle(bool),
    CycleRepeat,
    SetRepeat(RepeatMode),
    SetAutoAdvance(bool),
    /// How the songs of a context go over into each other, by the uris of the outgoing and the
    /// incoming one. An empty map turns it off.
    SetMix { context_uri: String, blends: HashMap<(String, String), Blend> },
    PreviewMix { songs: [(String, u64); 2], blend: Blend },
    /// Update an audible pair in place. Discard restores the saved blend without
    /// starting another audition.
    EditMix {
        context_uri: String,
        songs: [(String, u64); 2],
        blend: Option<Blend>,
        audition: bool,
    },
    StopMixPreview,
    /// Silence a preview while a control is being dragged; release is played later.
    HoldMixPreview,
    SetBlockedArtists(Vec<String>),
    SetOutput(Option<String>),
    ClearQueue,
    PlayNext(Track),
    AddToQueue(Track),
    /// Plays the item at this index of the published `upcoming` snapshot.
    PlayUpcoming(usize),
    /// Moves a track within the user queue, context order or autoplay tail.
    MoveUpcoming { from: usize, to: usize },
    AppendDj { revision: u64, tracks: Vec<Track> },
    SkipDjSpeech(bool),
    Stop,
    /// Replaces the context/volume without starting playback (used for restore).
    Restore {
        label: String,
        uri: String,
        tracks: Vec<Track>,
        index: usize,
        position_ms: u64,
        volume: f32,
    },
}

/// A handle to the background player service.
#[derive(Clone)]
pub struct Player {
    eq: Arc<EqShared>,
    tx: Sender<PlayerCommand>,
    shared: Arc<Mutex<Arc<PlayerState>>>,
}

impl Player {
    pub fn outputs() -> Vec<(String, String)> {
        AudioOutput::outputs()
    }
    pub fn spawn(session: AuthSession) -> Self {
        Self::spawn_with(session, AudioCache::default_dir())
    }

    pub fn spawn_with(session: AuthSession, cache: AudioCache) -> Self {
        let (tx, rx) = mpsc::channel::<PlayerCommand>();
        let shared = Arc::new(Mutex::new(Arc::new(PlayerState::default())));
        let shared2 = shared.clone();
        let eq = Arc::new(EqShared::new());
        let output_eq = eq.clone();
        std::thread::spawn(move || {
            // The formats an account may play say nothing about the next one.
            rustify_core::spclient::reset_format_access();
            let loader = match Loader::new(ApiClient::from_session(&session), cache.clone()) {
                Ok(loader) => loader,
                Err(e) => {
                    eprintln!("player runtime: {e}");
                    return;
                }
            };
            let sp = loader.sp.clone();
            loader.spawn(async move { sp.warm_up().await });
            let engine = Engine::new(shared2, rx, loader, cache, output_eq);
            engine.run();
        });
        Self { tx, shared, eq }
    }

    /// Cheap snapshot of the full player state.
    pub fn snapshot(&self) -> Arc<PlayerState> {
        self.shared.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn send(&self, cmd: PlayerCommand) {
        let _ = self.tx.send(cmd);
    }

    pub fn play_context(&self, label: String, uri: String, tracks: Vec<Track>, start: usize) {
        self.send(PlayerCommand::PlayContext {
            label,
            uri,
            tracks,
            start,
        });
    }

    pub fn play_track(&self, track: Track) {
        self.send(PlayerCommand::PlayTrack(track));
    }

    pub fn prefetch(&self, uri: &str) {
        if !uri.is_empty() {
            self.send(PlayerCommand::Prefetch(uri.to_string()));
        }
    }

    pub fn toggle_pause(&self) {
        self.send(PlayerCommand::TogglePause);
    }

    pub fn next(&self) {
        self.send(PlayerCommand::Next);
    }

    pub fn previous(&self) {
        self.send(PlayerCommand::Previous);
    }

    pub fn seek_ms(&self, ms: u64) {
        self.send(PlayerCommand::SeekMs(ms));
    }

    pub fn set_volume(&self, volume: f32) {
        self.send(PlayerCommand::SetVolume(volume));
    }

    pub fn reload_audio(&self) {
        self.send(PlayerCommand::ReloadAudio);
    }

    pub fn set_equalizer(&self, enabled: bool, gains: [f32; EQ_BANDS]) {
        self.eq.set(enabled, &gains);
    }

    pub fn equalizer(&self) -> &EqShared {
        &self.eq
    }

    pub fn toggle_shuffle(&self) {
        self.send(PlayerCommand::ToggleShuffle);
    }

    pub fn set_shuffle(&self, on: bool) {
        self.send(PlayerCommand::SetShuffle(on));
    }

    pub fn cycle_repeat(&self) {
        self.send(PlayerCommand::CycleRepeat);
    }

    pub fn set_repeat(&self, mode: RepeatMode) {
        self.send(PlayerCommand::SetRepeat(mode));
    }

    pub fn set_auto_advance(&self, on: bool) {
        self.send(PlayerCommand::SetAutoAdvance(on));
    }

    pub fn set_blocked_artists(&self, artists: Vec<String>) {
        self.send(PlayerCommand::SetBlockedArtists(artists));
    }

    pub fn play_next(&self, track: Track) {
        self.send(PlayerCommand::PlayNext(track));
    }

    pub fn add_to_queue(&self, track: Track) {
        self.send(PlayerCommand::AddToQueue(track));
    }

    pub fn play_upcoming(&self, index: usize) {
        self.send(PlayerCommand::PlayUpcoming(index));
    }

    pub fn move_upcoming(&self, from: usize, to: usize) {
        self.send(PlayerCommand::MoveUpcoming { from, to });
    }

    pub fn stop(&self) {
        self.send(PlayerCommand::Stop);
    }
}

/// Pure queue/context state machine, independent of audio I/O.
pub struct QueueModel {
    pub context_tracks: Vec<Track>,
    pub context_label: String,
    pub context_uri: String,
    pub context_index: usize,
    pub shuffle: bool,
    pub repeat: RepeatMode,
    shuffle_order: Vec<usize>,
    shuffle_pos: usize,
    pub up_next: Vec<Track>,
    pub auto_advance: bool,
    autoplay_tracks: Vec<Track>,
    autoplay_next: usize,
    autoplay_current: Option<usize>,
    seen_uris: HashSet<String>,
    before_dj: Option<(bool, RepeatMode, bool)>,
    revision: u64,
    skip_dj_speech: bool,
    blocked_artists: HashSet<String>,
    mix_context: String,
    blends: HashMap<(String, String), Blend>,
}

impl Default for QueueModel {
    fn default() -> Self {
        Self {
            context_tracks: Vec::new(),
            context_label: String::new(),
            context_uri: String::new(),
            context_index: 0,
            shuffle: false,
            repeat: RepeatMode::Off,
            shuffle_order: Vec::new(),
            shuffle_pos: 0,
            up_next: Vec::new(),
            auto_advance: true,
            autoplay_tracks: Vec::new(),
            autoplay_next: 0,
            autoplay_current: None,
            seen_uris: HashSet::new(),
            before_dj: None,
            revision: 0,
            skip_dj_speech: false,
            blocked_artists: HashSet::new(),
            mix_context: String::new(),
            blends: HashMap::new(),
        }
    }
}

fn time_seed(extra: usize) -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9E37_79B9_7F4A_7C15);
    nanos ^ ((extra as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ 0xA5A5_5A5A_1234_5678
}

fn shuffle_with_seed(len: usize, first: usize, mut seed: u64) -> Vec<usize> {
    if len == 0 {
        return Vec::new();
    }
    let first = first.min(len - 1);
    let mut rest: Vec<usize> = (0..len).filter(|i| *i != first).collect();
    for i in (1..rest.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let j = (seed as usize) % (i + 1);
        rest.swap(i, j);
    }
    let mut order = Vec::with_capacity(len);
    order.push(first);
    order.extend(rest);
    order
}

impl QueueModel {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_blocked_artists(&mut self, artists: Vec<String>) {
        self.blocked_artists = artists.into_iter().collect();
    }

    fn is_blocked(&self, track: &Track) -> bool {
        track
            .artists
            .iter()
            .any(|a| !a.uri.is_empty() && self.blocked_artists.contains(&a.uri))
    }

    pub fn set_context(&mut self, label: String, uri: String, tracks: Vec<Track>, start: usize) {
        if tracks.is_empty() {
            return;
        }
        let len = tracks.len();
        let mut start = start.min(len - 1);
        if uri == rustify_core::dj::URI {
            if self.skip_dj_speech {
                start = (start..len).find(|i| tracks[*i].narration.is_none()).unwrap_or(start);
            }
            self.before_dj.get_or_insert((self.shuffle, self.repeat, self.auto_advance));
            self.shuffle = false;
            self.repeat = RepeatMode::Off;
            self.auto_advance = true;
        } else if let Some((shuffle, repeat, advance)) = self.before_dj.take() {
            self.shuffle = shuffle;
            self.repeat = repeat;
            self.auto_advance = advance;
        }
        self.revision = self.revision.wrapping_add(1);
        self.context_tracks = tracks;
        self.context_label = label;
        self.context_uri = uri;
        self.context_index = start;
        self.up_next.clear();
        self.autoplay_tracks.clear();
        self.autoplay_next = 0;
        self.autoplay_current = None;
        self.seen_uris.clear();
        for t in &self.context_tracks {
            if !t.uri.is_empty() {
                self.seen_uris.insert(t.uri.clone());
            }
        }
        self.reset_shuffle(start);
    }

    pub fn set_single(&mut self, track: Track) {
        self.set_context("Single".into(), String::new(), vec![track], 0);
    }

    fn append_dj(&mut self, revision: u64, tracks: Vec<Track>) {
        if self.context_uri != rustify_core::dj::URI || self.revision != revision {
            return;
        }
        self.revision = self.revision.wrapping_add(1);
        // Keep a short rewind history without retaining hours of narration.
        let drop_count = self.context_index.saturating_sub(32);
        self.context_tracks.drain(..drop_count);
        self.context_index -= drop_count;
        self.context_tracks.extend(tracks);
    }

    /// Appends an autoplay continuation, skipping tracks already seen in this
    /// context/continuation. Returns the number of newly added tracks.
    pub fn append_autoplay(&mut self, tracks: Vec<Track>) -> usize {
        let mut added = 0;
        for t in tracks {
            if t.uri.is_empty() || self.is_blocked(&t) || !self.seen_uris.insert(t.uri.clone()) {
                continue;
            }
            self.autoplay_tracks.push(t);
            added += 1;
        }
        added
    }

    fn reset_shuffle(&mut self, first: usize) {
        if self.shuffle && !self.context_tracks.is_empty() {
            self.shuffle_order =
                shuffle_with_seed(self.context_tracks.len(), first, time_seed(first));
            self.shuffle_pos = 0;
        } else {
            self.shuffle_order.clear();
            self.shuffle_pos = 0;
        }
    }

    pub fn current_track(&self) -> Option<Track> {
        if let Some(t) = self
            .autoplay_current
            .and_then(|i| self.autoplay_tracks.get(i))
        {
            return Some(t.clone());
        }
        self.context_tracks.get(self.context_index).cloned()
    }

    pub fn set_shuffle(&mut self, on: bool) {
        if self.shuffle == on {
            return;
        }
        self.shuffle = on;
        self.reset_shuffle(self.context_index);
    }

    pub fn toggle_shuffle(&mut self) {
        self.set_shuffle(!self.shuffle);
    }

    pub fn cycle_repeat(&mut self) -> RepeatMode {
        self.repeat = match self.repeat {
            RepeatMode::Off => RepeatMode::Context,
            RepeatMode::Context => RepeatMode::Track,
            RepeatMode::Track => RepeatMode::Off,
        };
        self.repeat
    }

    fn next_context_index(&mut self, _auto: bool) -> Option<usize> {
        let len = self.context_tracks.len();
        if len == 0 {
            return None;
        }
        if self.shuffle {
            if self.shuffle_order.len() != len {
                self.shuffle_order = shuffle_with_seed(len, self.context_index.min(len - 1), time_seed(1));
                self.shuffle_pos = 0;
            }
            let mut n = self.shuffle_pos + 1;
            while n < self.shuffle_order.len() {
                let idx = self.shuffle_order[n];
                if idx < len {
                    self.shuffle_pos = n;
                    return Some(idx);
                }
                n += 1;
            }
            if self.repeat == RepeatMode::Context {
                let start = (time_seed(2) as usize) % len;
                self.shuffle_order = shuffle_with_seed(len, start, time_seed(start));
                self.shuffle_pos = 0;
                return Some(start);
            }
            None
        } else {
            let n = self.context_index + 1;
            if n < len {
                Some(n)
            } else if self.repeat == RepeatMode::Context {
                Some(0)
            } else {
                None
            }
        }
    }

    /// Returns the next playable track, taking the user queue first.
    pub fn next_track(&mut self, auto: bool) -> Option<Track> {
        while let Some(track) = self.up_next.first().cloned() {
            self.up_next.remove(0);
            if track.is_playable() && !self.is_blocked(&track) {
                return Some(track);
            }
        }
        let len = self.context_tracks.len();
        for _ in 0..len.max(1) {
            let Some(idx) = self.next_context_index(auto) else {
                break;
            };
            self.context_index = idx;
            if let Some(track) = self.context_tracks.get(idx) {
                if track.is_playable()
                    && !self.is_blocked(track)
                    && !(self.skip_dj_speech && track.narration.is_some())
                {
                    self.autoplay_current = None;
                    return Some(track.clone());
                }
            }
        }
        while self.autoplay_next < self.autoplay_tracks.len() {
            let idx = self.autoplay_next;
            self.autoplay_next += 1;
            if let Some(track) = self.autoplay_tracks.get(idx).cloned() {
                if track.is_playable() && !self.is_blocked(&track) {
                    self.autoplay_current = Some(idx);
                    return Some(track);
                }
            }
        }
        None
    }

    /// What `next_track` is about to return. `None` also when that is up to chance, as when a
    /// shuffled context starts over.
    fn peek_next(&self) -> Option<&Track> {
        let plays = |t: &&Track| t.is_playable() && !self.is_blocked(t);
        if let Some(track) = self.up_next.iter().find(plays) {
            return Some(track);
        }
        let len = self.context_tracks.len();
        let wraps = self.repeat == RepeatMode::Context;
        let song = |i: usize| {
            self.context_tracks.get(i).filter(plays).filter(|t| !(self.skip_dj_speech && t.narration.is_some()))
        };
        let next = if self.shuffle {
            let next = self.shuffle_order.iter().skip(self.shuffle_pos + 1).find_map(|&i| song(i));
            if next.is_none() && wraps || self.shuffle_order.len() != len {
                return None;
            }
            next
        } else {
            let again = if wraps { 0..len.min(self.context_index + 1) } else { 0..0 };
            (self.context_index + 1..len).chain(again).find_map(song)
        };
        next.or_else(|| self.autoplay_tracks.iter().skip(self.autoplay_next).find(plays))
    }

    /// The song `current` is to be blended into, and how.
    fn next_blend(&self, current: &Track) -> Option<(&Track, Blend)> {
        if !self.auto_advance || self.repeat == RepeatMode::Track
            || self.blends.is_empty() || self.context_uri != self.mix_context {
            return None;
        }
        let next = self.peek_next().filter(|t| t.narration.is_none())?;
        let blend = self.blends.get(&(current.uri.clone(), next.uri.clone()))?;
        Some((next, *blend))
    }

    /// Advances to a song that already plays. The queue may have changed since it was chosen.
    fn advance_to(&mut self, uri: &str) {
        if self.peek_next().is_some_and(|t| t.uri == uri) {
            self.next_track(true);
        } else if let Some(i) = self.upcoming(usize::MAX).iter().position(|u| u.track.uri == uri) {
            self.select_upcoming(i);
        }
    }

    /// Returns the previous track (caller handles >3s restart behavior itself).
    pub fn previous_track(&mut self) -> Option<Track> {
        let len = self.context_tracks.len();
        if len == 0 {
            return None;
        }
        if let Some(mut cur) = self.autoplay_current {
            while cur > 0 {
                cur -= 1;
                if let Some(t) = self.autoplay_tracks.get(cur) {
                    if t.is_playable() && !self.is_blocked(t) {
                        self.autoplay_current = Some(cur);
                        self.autoplay_next = cur + 1;
                        return Some(t.clone());
                    }
                }
            }
            self.autoplay_current = None;
            self.autoplay_next = 0;
            if let Some(t) = self.context_tracks.get(self.context_index) {
                if t.is_playable() && !self.is_blocked(t) {
                    return Some(t.clone());
                }
            }
        }
        if self.shuffle {
            if self.shuffle_order.len() != len {
                self.reset_shuffle(self.context_index.min(len - 1));
                return None;
            }
            while self.shuffle_pos > 0 {
                self.shuffle_pos -= 1;
                let idx = self.shuffle_order[self.shuffle_pos];
                if let Some(t) = self.context_tracks.get(idx) {
                    if t.is_playable() && !self.is_blocked(t) {
                        self.context_index = idx;
                        return Some(t.clone());
                    }
                }
            }
            None
        } else if self.skip_dj_speech && self.before_dj.is_some() {
            let idx = (0..self.context_index).rev().find(|i| {
                let t = &self.context_tracks[*i];
                t.narration.is_none() && !self.is_blocked(t)
            })?;
            self.context_index = idx;
            self.context_tracks.get(idx).cloned()
        } else {
            if self.context_index > 0 {
                for idx in (0..self.context_index).rev() {
                    if let Some(t) = self.context_tracks.get(idx) {
                        if t.is_playable() && !self.is_blocked(t) {
                            self.context_index = idx;
                            return Some(t.clone());
                        }
                    }
                }
            }
            if self.repeat == RepeatMode::Context {
                for idx in (0..len).rev() {
                    if let Some(t) = self.context_tracks.get(idx) {
                        if t.is_playable() && !self.is_blocked(t) {
                            self.context_index = idx;
                            return Some(t.clone());
                        }
                    }
                }
            }
            None
        }
    }

    pub fn play_context_index(&mut self, idx: usize) -> Option<Track> {
        let track = self.context_tracks.get(idx)?.clone();
        self.context_index = idx;
        self.autoplay_current = None;
        if self.shuffle {
            self.reset_shuffle(idx);
        }
        Some(track)
    }

    pub fn add_to_queue(&mut self, track: Track) {
        self.up_next.push(track);
    }

    pub fn play_next(&mut self, track: Track) {
        self.up_next.insert(0, track);
    }

    /// Upcoming list: user queue first, then context order (respecting shuffle
    /// and repeat-context wrapping).
    pub fn upcoming(&self, limit: usize) -> Vec<UpcomingItem> {
        let mut out = Vec::new();
        for (i, t) in self.up_next.iter().enumerate() {
            if self.is_blocked(t) {
                continue;
            }
            if out.len() >= limit {
                return out;
            }
            out.push(UpcomingItem {
                source: UpcomingSource::UserQueue(i),
                track: t.clone(),
            });
        }
        let len = self.context_tracks.len();
        if len == 0 {
            return out;
        }
        if self.shuffle && self.shuffle_order.len() == len {
            let mut n = self.shuffle_pos + 1;
            while n < len && out.len() < limit {
                let idx = self.shuffle_order[n];
                if let Some(t) = self.context_tracks.get(idx) {
                    if !self.is_blocked(t) {
                        out.push(UpcomingItem {
                            source: UpcomingSource::Context(idx),
                            track: t.clone(),
                        });
                    }
                }
                n += 1;
            }
            if self.repeat == RepeatMode::Context {
                let mut n = 0;
                while n < len && out.len() < limit {
                    let idx = self.shuffle_order[n];
                    if let Some(t) = self.context_tracks.get(idx) {
                        if !self.is_blocked(t) {
                            out.push(UpcomingItem {
                                source: UpcomingSource::Context(idx),
                                track: t.clone(),
                            });
                        }
                    }
                    n += 1;
                }
            }
        } else {
            for idx in self.context_index + 1..len {
                if self.skip_dj_speech && self.context_tracks[idx].narration.is_some() {
                    continue;
                }
                if self.is_blocked(&self.context_tracks[idx]) {
                    continue;
                }
                if out.len() >= limit {
                    return out;
                }
                out.push(UpcomingItem {
                    source: UpcomingSource::Context(idx),
                    track: self.context_tracks[idx].clone(),
                });
            }
            if self.repeat == RepeatMode::Context {
                for idx in 0..=self.context_index.min(len - 1) {
                    if out.len() >= limit {
                        break;
                    }
                    if let Some(t) = self.context_tracks.get(idx) {
                        if self.is_blocked(t) {
                            continue;
                        }
                        out.push(UpcomingItem {
                            source: UpcomingSource::Context(idx),
                            track: t.clone(),
                        });
                    }
                }
            }
        }
        if self.repeat != RepeatMode::Context {
            let mut idx = self.autoplay_next;
            while idx < self.autoplay_tracks.len() && out.len() < limit {
                if let Some(t) = self.autoplay_tracks.get(idx) {
                    if !self.is_blocked(t) {
                        out.push(UpcomingItem {
                            source: UpcomingSource::Autoplay(idx),
                            track: t.clone(),
                        });
                    }
                }
                idx += 1;
            }
        }
        out
    }

    /// Reorders an item inside the current upcoming snapshot. Tracks can move
    /// within the user queue, the context order or the autoplay tail.
    pub fn move_upcoming(&mut self, from: usize, to: usize) -> bool {
        if from == to {
            return false;
        }
        let items = self.upcoming(usize::MAX);
        let (Some(a), Some(b)) = (items.get(from), items.get(to)) else {
            return false;
        };
        match (a.source, b.source) {
            (UpcomingSource::UserQueue(fi), UpcomingSource::UserQueue(ti)) => {
                if fi >= self.up_next.len() || ti >= self.up_next.len() {
                    return false;
                }
                let track = self.up_next.remove(fi);
                self.up_next.insert(ti, track);
                true
            }
            (UpcomingSource::Context(fi), UpcomingSource::Context(ti)) => {
                if fi == ti {
                    return false;
                }
                if self.shuffle {
                    let Some(fp) = self.shuffle_order.iter().position(|x| *x == fi) else {
                        return false;
                    };
                    let Some(tp) = self.shuffle_order.iter().position(|x| *x == ti) else {
                        return false;
                    };
                    if fp <= self.shuffle_pos || tp <= self.shuffle_pos {
                        return false;
                    }
                    let idx = self.shuffle_order.remove(fp);
                    self.shuffle_order.insert(tp, idx);
                    true
                } else {
                    if fi >= self.context_tracks.len()
                        || ti >= self.context_tracks.len()
                        || fi == self.context_index
                        || ti == self.context_index
                    {
                        return false;
                    }
                    let current = self.context_index;
                    let track = self.context_tracks.remove(fi);
                    self.context_tracks.insert(ti, track);
                    let mut c = current;
                    if fi < c {
                        c -= 1;
                    }
                    if ti <= c {
                        c += 1;
                    }
                    self.context_index = c.min(self.context_tracks.len().saturating_sub(1));
                    true
                }
            }
            (UpcomingSource::Autoplay(fi), UpcomingSource::Autoplay(ti)) => {
                if fi >= self.autoplay_tracks.len()
                    || ti >= self.autoplay_tracks.len()
                    || fi == ti
                    || self.autoplay_current == Some(fi)
                    || self.autoplay_current == Some(ti)
                {
                    return false;
                }
                let track = self.autoplay_tracks.remove(fi);
                self.autoplay_tracks.insert(ti, track);
                if let Some(cur) = self.autoplay_current {
                    let mut c = cur;
                    if fi < c {
                        c -= 1;
                    }
                    if ti <= c {
                        c += 1;
                    }
                    self.autoplay_current = Some(c);
                }
                true
            }
            _ => false,
        }
    }

    /// Selects an item from the current upcoming snapshot by index.
    pub fn select_upcoming(&mut self, upcoming_index: usize) -> Option<Track> {
        let items = self.upcoming(usize::MAX);
        let item = items.get(upcoming_index)?;
        match item.source {
            UpcomingSource::UserQueue(i) => {
                if i < self.up_next.len() {
                    let track = self.up_next.remove(i);
                    Some(track)
                } else {
                    None
                }
            }
            UpcomingSource::Context(idx) => self.play_context_index(idx),
            UpcomingSource::Autoplay(idx) => {
                if idx >= self.autoplay_tracks.len() {
                    return None;
                }
                self.autoplay_current = Some(idx);
                self.autoplay_next = idx + 1;
                self.autoplay_tracks.get(idx).cloned()
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Background engine

struct AutoplayJob {
    key: (String, String),
    rx: Receiver<Result<Vec<Track>, String>>,
}

/// The song that is to be mixed into the end of the current one.
struct ComingSong {
    track: Track,
    blend: Blend,
    stage: ComingStage,
}

enum ComingStage {
    /// Waits for its time, or for the download.
    Fetching,
    Opening(Receiver<Result<(u32, StreamDecoder), String>>),
    /// The output has it. Holds the format label, format number and sample rate.
    Ready(String, u32, u32),
    /// The current song ends the normal way.
    Failed,
}

struct Engine {
    output: Option<String>,
    shared: Arc<Mutex<Arc<PlayerState>>>,
    rx: Receiver<PlayerCommand>,
    loader: Loader,
    /// The download behind the current track, if it did not come from the cache.
    active: Option<Arc<Load>>,
    cache: AudioCache,
    queue: QueueModel,
    state: PlayerState,
    player: Option<AudioOutput>,
    pending: Option<Track>,
    pending_seek: Option<u64>,
    /// The pending track is being reloaded where it was paused.
    pending_paused: bool,
    transfer_sync: Option<(Instant, u64, String)>,
    stop_requested: bool,
    autoplay: Option<AutoplayJob>,
    autoplay_suppress: Option<(String, String)>,
    eq: Arc<EqShared>,
    /// The pending track was chosen by playback finishing, not by a user action.
    pending_auto: bool,
    auto_skips: u8,
    dj_levels: Vec<f32>,
    device_losses: Vec<Instant>,
    /// Recent stream failures, for the retry/skip budget.
    stream_failures: Vec<Instant>,
    coming: Option<ComingSong>,
    bypassed_from: Option<String>,
    preview: Option<preview::Preview>,
    /// The preview paused the main output and has not resumed it yet.
    preview_holds_main: bool,
}

impl Engine {
    fn new(
        shared: Arc<Mutex<Arc<PlayerState>>>,
        rx: Receiver<PlayerCommand>,
        loader: Loader,
        cache: AudioCache,
        eq: Arc<EqShared>,
    ) -> Self {
        let state = PlayerState {
            auto_advance: true,
            ..Default::default()
        };
        Self {
            output: None,
            shared,
            rx,
            loader,
            active: None,
            cache,
            queue: QueueModel::new(),
            state,
            player: None,
            pending: None,
            pending_seek: None,
            pending_paused: false,
            transfer_sync: None,
            stop_requested: false,
            autoplay: None,
            autoplay_suppress: None,
            eq,
            pending_auto: false,
            auto_skips: 0,
            dj_levels: Vec::new(),
            device_losses: Vec::new(),
            stream_failures: Vec::new(),
            coming: None,
            bypassed_from: None,
            preview: None,
            preview_holds_main: false,
        }
    }

    fn can_autoplay(&self) -> bool {
        self.queue.before_dj.is_none() && self.queue.auto_advance && self.queue.repeat == RepeatMode::Off
    }

    /// Playback context used for autoplay resolution: the real context URI,
    /// or the track itself for single-track playback.
    fn autoplay_seed(&self) -> Option<(String, String)> {
        let seed = self.state.now_playing.as_ref()?;
        if !seed.uri.starts_with("spotify:track:") {
            return None;
        }
        let context = if self.queue.context_uri.is_empty() {
            seed.uri.clone()
        } else {
            self.queue.context_uri.clone()
        };
        if !context.starts_with("spotify:") || rustify_core::local_files::is_local_uri(&context) {
            return None;
        }
        let context = if context == catalog::COLLECTION_TRACKS_URI {
            catalog::LIKED_SONGS_URI.to_string()
        } else {
            context
        };
        Some((context, seed.uri.clone()))
    }

    /// Fetch the autoplay continuation in the background while the last
    /// context track is still playing, so the transition stays gapless.
    fn maybe_prefetch_autoplay(&mut self) {
        if !self.can_autoplay() || !self.queue.upcoming(1).is_empty() {
            return;
        }
        let Some((context, recent)) = self.autoplay_seed() else {
            return;
        };
        let key = (context.clone(), recent.clone());
        if self.autoplay_suppress.as_ref() == Some(&key) {
            return;
        }
        if self.autoplay.as_ref().is_some_and(|j| j.key == key) {
            return;
        }
        let (tx, rx) = mpsc::channel();
        let (sp, api) = (self.loader.sp.clone(), self.loader.api.clone());
        self.loader.spawn(async move {
            let res = catalog::load_autoplay(&sp, &api, &context, &recent)
                .await
                .map_err(|e| e.to_string());
            let _ = tx.send(res);
        });
        self.autoplay = Some(AutoplayJob { key, rx });
    }

    /// Moves a finished autoplay prefetch into the queue while the last context
    /// track is still playing. This makes manual Next work at the end and lets
    /// `upcoming` show the continuation immediately.
    fn absorb_autoplay(&mut self) {
        let fetched = match self.autoplay.as_ref() {
            Some(job) => Some((job.key.clone(), job.rx.try_recv())),
            None => None,
        };
        let Some((key, res)) = fetched else {
            return;
        };
        match res {
            Ok(Ok(tracks)) => {
                self.autoplay = None;
                if self.queue.append_autoplay(tracks) > 0 {
                    self.sync_queue_state();
                    self.publish();
                    if self.state.playing && self.queue.auto_advance {
                        self.prefetch_next();
                    }
                }
            }
            Ok(Err(_)) | Err(TryRecvError::Disconnected) => {
                self.autoplay = None;
                self.autoplay_suppress = Some(key);
            }
            Err(TryRecvError::Empty) => {}
        }
    }

    fn empty_next(&mut self) {
        self.state.empty_next_serial = self.state.empty_next_serial.wrapping_add(1);
        self.publish();
    }

    /// Manual Next at the end of a context: fetch/attach autoplay and start it.
    fn next_from_autoplay(&mut self) -> bool {
        if !self.can_autoplay() || self.autoplay_seed().is_none() {
            self.empty_next();
            return false;
        }
        self.state.playing = false;
        self.state.paused = false;
        self.state.audio_loading = true;
        self.state.format_label = "Finding more music…".into();
        self.state.stream_format = None;
        self.state.sample_rate = 0;
        self.publish();
        self.fade_player();
        self.player = None;
        self.maybe_prefetch_autoplay();
        if let Some(tracks) = self.wait_for_autoplay() {
            if self.stop_requested || self.pending.is_some() {
                return true;
            }
            if self.queue.append_autoplay(tracks) > 0 {
                if let Some(t) = self.queue.next_track(true) {
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_seek = None;
                    self.pending_auto = false;
                    self.auto_skips = 0;
                    return true;
                }
            }
        }
        if self.pending.is_some() || self.stop_requested {
            return true;
        }
        self.state.audio_loading = false;
        self.state.format_label.clear();
        self.state.stream_format = None;
        self.state.sample_rate = 0;
        self.empty_next();
        true
    }

    /// Waits for the prefetched autoplay batch while keeping player commands
    /// responsive. Returns `None` on stop/context change/error.
    fn wait_for_autoplay(&mut self) -> Option<Vec<Track>> {
        let started = Instant::now();
        loop {
            while let Ok(cmd) = self.rx.try_recv() {
                match cmd {
                    PlayerCommand::Stop => {
                        self.pending = None;
                        self.pending_seek = None;
                        self.stop_requested = true;
                        self.state.playing = false;
                        self.state.paused = false;
                        self.state.audio_loading = false;
                        self.state.position_ms = 0;
                        self.state.format_label.clear();
                        self.state.stream_format = None;
                        self.state.sample_rate = 0;
                        self.autoplay = None;
                        self.publish();
                        return None;
                    }
                    PlayerCommand::TogglePause => {}
                    other => {
                        let changes = self.apply_meta_command(other);
                        if changes {
                            self.autoplay = None;
                            self.state.audio_loading = false;
                            self.state.format_label.clear();
                            self.state.stream_format = None;
                            self.state.sample_rate = 0;
                            return None;
                        }
                    }
                }
            }
            let result = match self.autoplay.as_ref() {
                Some(job) => match job.rx.try_recv() {
                    Ok(res) => Some(res),
                    Err(TryRecvError::Empty) => None,
                    Err(TryRecvError::Disconnected) => {
                        Some(Err("autoplay worker stopped".to_string()))
                    }
                },
                None => return None,
            };
            if let Some(res) = result {
                self.autoplay = None;
                return match res {
                    Ok(tracks) if !tracks.is_empty() => Some(tracks),
                    _ => None,
                };
            }
            if started.elapsed() > Duration::from_secs(20) {
                self.autoplay = None;
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn prefetch_uri(&mut self, uri: &str) {
        if uri.is_empty()
            || rustify_core::local_files::is_local_uri(uri)
            || self.cache.open(uri).is_some()
        {
            return;
        }
        if self.state.is_playing()
            && self.state.now_playing.as_ref().is_some_and(|t| t.uri == uri)
        {
            return;
        }
        self.loader.open(uri, false);
    }

    /// Warm the shared in-memory/disk cache for the next queue item in the
    /// background so auto-advance can start without a network round trip.
    fn prefetch_next(&mut self) {
        if !self.queue.auto_advance || self.queue.repeat == RepeatMode::Track {
            return;
        }
        let Some(next) = self
            .queue
            .upcoming(4)
            .into_iter()
            .map(|u| u.track)
            .find(|t| t.narration.is_none())
        else {
            return;
        };
        if next.duration_ms > 10 * 60 * 1000 {
            return;
        }
        self.prefetch_uri(&next.uri);
    }

    fn publish(&self) {
        let mut g = self.shared.lock().unwrap_or_else(|e| e.into_inner());
        *g = Arc::new(self.state.clone());
    }

    fn sync_queue_state(&mut self) {
        self.state.context_uri = self.queue.context_uri.clone();
        self.state.context_label = self.queue.context_label.clone();
        self.state.context_len = self.queue.context_tracks.len();
        self.state.context_revision = self.queue.revision;
        self.state.context_index = self.queue.context_index;
        self.state.shuffle = self.queue.shuffle;
        self.state.repeat = self.queue.repeat;
        self.state.auto_advance = self.queue.auto_advance;
        self.state.upcoming = Arc::new(self.queue.upcoming(64));
        self.refresh_duration();
    }

    fn fade_player(&mut self) {
        // The next track can load while the old one fades out.
        let next = self.pending.as_ref().filter(|t| t.narration.is_none());
        if let Some(uri) = next.map(|t| t.uri.clone()) {
            self.start_load(&uri);
        }
        if self.state.ab_repeat_available || self.state.ab_repeat != AbRepeat::Off {
            self.state.ab_repeat_available = false;
            self.state.ab_repeat.clear();
            self.publish();
        }
        if let Some(player) = self.player.take() {
            player.fade_out(Duration::from_millis(190));
        }
        self.end_blend();
    }

    /// How long the player bar shows for a song: cut at the point where a mix takes over, so
    /// the outgoing song's scale ends when the incoming one starts, while its tail blends under.
    fn display_duration(&self, track: &Track, full: u64) -> u64 {
        if full == 0 || self.state.ab_repeat != AbRepeat::Off
            || !self.queue.current_track().is_some_and(|c| c.uri == track.uri) {
            return full;
        }
        self.queue.next_blend(track).map_or(full, |(_, blend)| blend.leave_ms.clamp(1, full))
    }

    /// The length the bar should show now, when it differs from the one it has.
    fn shown_duration(&self) -> Option<u64> {
        let track = self.state.now_playing.as_ref()?;
        let full = if track.duration_ms == 0 {
            self.player.as_ref().map_or(0, |p| p.total_ms())
        } else {
            track.duration_ms
        };
        let shown = self.display_duration(track, full);
        (shown > 0 && shown != self.state.duration_ms).then_some(shown)
    }

    /// Keeps the shown length equal to the transition the queue would take from here.
    fn refresh_duration(&mut self) -> bool {
        if let Some(shown) = self.shown_duration() {
            self.state.duration_ms = shown;
            return true;
        }
        false
    }

    /// Starts downloading a track that is neither local nor cached.
    fn start_load(&mut self, uri: &str) {
        self.release_load(Some(uri));
        if self.active.is_none()
            && uri.starts_with("spotify:")
            && !rustify_core::local_files::is_local_uri(uri)
            && self.cache.open(uri).is_none()
        {
            self.active = Some(self.loader.open(uri, true));
        }
    }

    /// Stops the current track's download unless it is `keep`.
    fn release_load(&mut self, keep: Option<&str>) {
        if let Some(load) = self.active.take() {
            if keep == Some(load.uri.as_str()) && !load.is_done() {
                self.active = Some(load);
            } else {
                self.loader.cancel(&load);
            }
        }
    }

    /// Opens a finished download. A file that does not play is deleted, so the
    /// track is fetched again instead of failing every time.
    fn open_cached(&self, uri: &str) -> Option<(u32, StreamDecoder)> {
        let (format, file) = self.cache.open(uri)?;
        self.cache.touch(uri);
        match cached_decoder(file) {
            Ok(decoder) => {
                Some((format, decoder))
            }
            Err(e) => {
                eprintln!("dropping broken cache entry {uri}: {e}");
                self.cache.remove(uri);
                self.cache.remove_pin(uri);
                None
            }
        }
    }

    /// Waits for a download to become playable while commands keep working.
    /// `None` means another command took over.
    fn wait_for_load(
        &mut self,
        load: &Load,
    ) -> Option<Result<Loaded, SpotifyError>> {
        let started = Instant::now();
        loop {
            if self.drain_during_load() {
                return None;
            }
            if let Some(res) = load.wait(Duration::from_millis(15)) {
                return Some(res);
            }
            if started.elapsed() >= LOAD_TIMEOUT {
                // Bounded wait: cancel the download so its readers wake,
                // and report a timeout the caller can retry or skip past
                // instead of loading forever.
                self.release_load(None);
                return Some(Err(SpotifyError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "track download timed out",
                ))));
            }
        }
    }

    /// Records a stream failure and returns how many there have been inside
    /// the shared retry/skip window, including this one.
    fn note_stream_failure(&mut self) -> usize {
        self.stream_failures
            .retain(|at| at.elapsed() < STREAM_FAILURE_WINDOW);
        self.stream_failures.push(Instant::now());
        self.stream_failures.len()
    }

    /// After a stall or broken stream: reopen the same track at `pos` while
    /// the retry budget lasts, then auto-skip (capped), else fail with
    /// `message` and keep `pos` for a manual resume. Returns with a pending
    /// track queued or the failure published; the caller returns either way.
    fn recover_stream(&mut self, pos: u64, message: String) {
        let failures = self.note_stream_failure();
        if failures <= MAX_STREAM_RETRIES {
            if let Some(track) = self.state.now_playing.clone() {
                self.pending_seek = Some(pos);
                self.pending_paused = false;
                self.pending = Some(track);
                self.pending_auto = false;
                self.release_load(None);
                self.state.audio_loading = true;
                self.state.playing = false;
                self.publish();
                self.fade_player();
                return;
            }
        }
        if failures <= MAX_AUTO_SKIPS as usize && self.queue.auto_advance {
            if let Some(next) = self.queue.next_track(true) {
                self.sync_queue_state();
                self.pending = Some(next);
                self.pending_seek = None;
                self.pending_auto = true;
                self.release_load(None);
                self.player = None;
                return;
            }
        }
        self.fail(message);
        // Pressing play continues from here.
        self.pending_seek = Some(pos);
    }

    /// Picks the track after one that cannot be played. Only for tracks the
    /// player chose itself: a track the user picked should report its error.
    fn skip_broken(&mut self, auto: bool) -> Option<Track> {
        if !auto || !self.queue.auto_advance || self.auto_skips >= MAX_AUTO_SKIPS {
            return None;
        }
        let next = self.queue.next_track(true)?;
        self.auto_skips += 1;
        self.sync_queue_state();
        Some(next)
    }

    /// Forgets the coming song once the output that was to play it is gone.
    fn end_blend(&mut self) {
        self.coming = None;
        self.bypassed_from = None;
        self.state.mixing_from = None;
        if self.state.mixing {
            self.state.mixing = false;
            self.publish();
        }
    }

    /// Gets the next song ready for its blend, and takes it back when that is no longer wanted.
    fn prepare_blend(&mut self, pos: u64) {
        let Some(player) = &self.player else { return };
        if self.state.mixing || self.bypassed_from.is_some() {
            return;
        }
        let wanted = self.state.now_playing.as_ref()
            .filter(|_| self.state.ab_repeat == AbRepeat::Off)
            .and_then(|current| self.queue.next_blend(current))
            // At `leave_ms` itself the output is just about to begin.
            .filter(|(_, blend)| pos <= blend.leave_ms && blend.leave_ms - pos <= BLEND_FETCH_MS);
        let same = match (&mut self.coming, &wanted) {
            (Some(coming), Some((track, blend))) if coming.track.uri == track.uri => {
                if coming.blend == *blend {
                    true
                } else if matches!(coming.stage, ComingStage::Fetching | ComingStage::Opening(_))
                    || matches!(coming.stage, ComingStage::Ready(..)) && player.update_blend(*blend, false)
                {
                    coming.blend = *blend;
                    true
                } else {
                    false
                }
            }
            (None, None) => true,
            _ => false,
        };
        if !same {
            let wanted = wanted.map(|(track, blend)| (track.clone(), blend));
            if !player.drop_next() {
                // It began just now, and runs to its end.
                return;
            }
            self.coming = None;
            if let Some((track, blend)) = wanted {
                self.prefetch_uri(&track.uri);
                self.coming = Some(ComingSong { track, blend, stage: ComingStage::Fetching });
            }
        }
        let (Some(coming), Some(player)) = (&mut self.coming, &self.player) else { return };
        match &coming.stage {
            ComingStage::Fetching if coming.blend.leave_ms - pos <= BLEND_OPEN_MS => {
                let uri = coming.track.uri.clone();
                let cached = self.cache.open(&uri).or_else(|| self.cache.open(&known_relink(&uri)?));
                if cached.is_none() && !rustify_core::local_files::is_local_uri(&uri) {
                    return;
                }
                let (tx, rx) = mpsc::channel();
                std::thread::spawn(move || {
                    let opened = match cached {
                        Some((format, file)) => cached_decoder(file).map(|audio| (format, audio)),
                        None => rustify_core::local_files::path_for_uri(&uri)
                            .ok_or_else(|| "local file is not registered".to_string())
                            .and_then(|path| StreamDecoder::file(&path))
                            .map(|audio| (100, audio)),
                    };
                    let _ = tx.send(opened);
                });
                coming.stage = ComingStage::Opening(rx);
            }
            ComingStage::Opening(rx) => match rx.try_recv() {
                Ok(Ok((format, audio))) => {
                    let rate = audio.sample_rate();
                    let label = Self::audio_format_label(format, rate);
                    coming.stage = if player.blend_into(audio, coming.track.duration_ms, coming.blend) {
                        ComingStage::Ready(label, format, rate)
                    } else {
                        ComingStage::Failed
                    };
                }
                Err(TryRecvError::Empty) => {}
                Ok(Err(_)) | Err(TryRecvError::Disconnected) => coming.stage = ComingStage::Failed,
            },
            _ => {}
        }
    }

    /// Keeps up with a blend in the output. `true` when the incoming song has become the current one.
    fn follow_blend(&mut self) -> bool {
        let Some(player) = &self.player else { return false };
        let coming = if player.take_handover() { self.coming.take() } else { None };
        let mixing = player.is_mixing();
        if self.bypassed_from.is_some() {
            if mixing {
                return false;
            }
            self.bypassed_from = None;
        }
        let mut changed = self.state.mixing != mixing;
        if !mixing && self.state.mixing {
            // A seek ended it, and the way there may lead to it once more.
            self.coming = None;
            self.state.mixing_from = None;
        }
        self.state.mixing = mixing;
        let handed_over = coming.is_some();
        if let Some(ComingSong { track, blend, stage: ComingStage::Ready(format_label, format, sample_rate) }) = coming {
            self.state.mixing_from = self.state.now_playing.as_ref().filter(|_| mixing).map(|a| (a.uri.clone(), blend));
            self.queue.advance_to(&track.uri);
            self.auto_skips = 0;
            self.state.playback_generation = self.state.playback_generation.wrapping_add(1);
            self.state.finished_serial = self.state.finished_serial.wrapping_add(1);
            self.state.position_ms = player.position_ms();
            self.state.now_playing = Some(track.clone());
            let full = if track.duration_ms == 0 { player.total_ms() } else { track.duration_ms };
            self.state.duration_ms = self.display_duration(&track, full);
            self.state.ab_repeat.clear();
            self.state.ab_repeat_available = self.state.ab_output_available(self.state.duration_ms);
            self.state.format_label = format_label;
            self.state.stream_format = Some(format);
            self.state.sample_rate = sample_rate;
            self.state.error = None;
            self.sync_queue_state();
            changed = true;
        }
        if changed {
            self.publish();
        }
        handed_over
    }

    fn fail(&mut self, message: String) {
        self.pending_paused = false;
        self.state.ab_repeat_available = false;
        self.state.ab_repeat.clear();
        self.state.audio_loading = false;
        self.state.playing = false;
        self.state.paused = false;
        self.state.error = Some(message);
        self.state.error_serial = self.state.error_serial.wrapping_add(1);
        self.player = None;
        self.publish();
    }

    /// Takes a track queued by a command received while the previous load was
    /// in flight. Returns `false` when loading should stop.
    fn take_loaded_pending(&mut self, track: &mut Track, auto: &mut bool) -> bool {
        match self.pending.take() {
            Some(next) => {
                *auto = self.pending_auto;
                self.pending_auto = false;
                *track = next;
                true
            }
            None => false,
        }
    }

    fn start_pending(&mut self, mut track: Track) {
        // Load/decrypt/decode with command draining between blocking stages.
        let mut auto = self.pending_auto;
        self.pending_auto = false;
        'load: loop {
            track = self.begin_track(track);
            self.release_load(Some(&track.uri));
            if let Some(clip) = &track.narration {
                match clip.decode() {
                    Ok(audio) => {
                        let window = (audio.sample_rate as usize / 40 * audio.channels as usize).max(1);
                        self.dj_levels = audio.samples.chunks(window).map(|samples| {
                            let energy = samples.iter().map(|s| s*s).sum::<f32>() / samples.len() as f32;
                            (energy.sqrt() * 5.).min(1.)
                        }).collect();
                        self.play_audio(track, 101, audio)
                    }
                    Err(_) => {
                        if let Some(next) = self.queue.next_track(true) {
                            self.sync_queue_state();
                            track = next;
                            continue 'load;
                        }
                        self.fail("DJ voice unavailable".into());
                    }
                }
                return;
            }
            if rustify_core::local_files::is_local_uri(&track.uri) {
                self.state.format_label = "Decoding local file…".into();
                self.state.stream_format = None;
                self.state.sample_rate = 0;
                self.publish();
                let decoded = match rustify_core::local_files::path_for_uri(&track.uri) {
                    Some(path) => StreamDecoder::file(&path),
                    None => Err("local file is not registered (run local-scan)".into()),
                };
                if self.drain_during_load() {
                    if self.take_loaded_pending(&mut track, &mut auto) {
                        continue 'load;
                    }
                    return;
                }
                match decoded {
                    Ok(audio) => self.play_stream(track, 100, audio),
                    Err(e) => {
                        // A moved or deleted file must not stop the queue.
                        if let Some(next) = self.skip_broken(auto) {
                            track = next;
                            continue 'load;
                        }
                        self.fail(format!("Decode error: {e}"))
                    }
                }
                return;
            }
            let mut opened: Option<Result<(u32, StreamDecoder), SpotifyError>> =
                self.open_cached(&track.uri).map(Ok);
            if opened.is_none() {
                self.start_load(&track.uri);
                // Finished between the two checks above.
                opened = self.open_cached(&track.uri).map(Ok);
            }
            let load = self.active.clone();
            let interrupted = match (&opened, load) {
                (None, Some(load)) => match self.wait_for_load(&load) {
                    Some(res) => {
                        opened = Some(match res {
                            Ok(Loaded::Cached(uri)) => self.open_cached(&uri).map(Ok).unwrap_or_else(|| {
                                Err(SpotifyError::Io(std::io::Error::other(
                                    "cache entry is not playable",
                                )))
                            }),
                            Ok(Loaded::Stream(format, audio)) => match StreamDecoder::growing(audio) {
                                Ok(decoder) => Ok((format, decoder)),
                                Err(e) => {
                                    // The stream cannot be decoded; stop feeding it.
                                    self.release_load(None);
                                    self.cache.remove(&track.uri);
                                    self.cache.remove_pin(&track.uri);
                                    self.fail(format!("Decode error: {e}"));
                                    return;
                                }
                            },
                            Err(e) => Err(e),
                        });
                        false
                    }
                    None => true,
                },
                _ => self.drain_during_load(),
            };
            if interrupted {
                if self.take_loaded_pending(&mut track, &mut auto) {
                    continue 'load;
                }
                // A paused load goes on so that resuming is quick.
                if self.stop_requested {
                    self.release_load(None);
                }
                return;
            }
            match opened {
                Some(Ok((format, decoder))) => self.play_stream(track, format, decoder),
                Some(Err(e)) => {
                    // A license-restricted, timed-out or rate-limited track
                    // must not halt auto-advance: skip it and try the
                    // following queue/autoplay entry. A track the user
                    // picked still reports its error.
                    let skippable = license_restricted(&e)
                        || e.is_rate_limited()
                        || matches!(&e, SpotifyError::Io(io)
                            if io.kind() == std::io::ErrorKind::TimedOut);
                    if skippable {
                        if let Some(next) = self.skip_broken(auto) {
                            track = next;
                            continue 'load;
                        }
                    }
                    self.fail(format!("Playback error: {e}"));
                }
                None => {
                    if let Some(next) = self.skip_broken(auto) {
                        track = next;
                        continue 'load;
                    }
                    self.fail("Playback error: this track cannot be played".into());
                }
            }
            return;
        }
    }

    fn audio_format_label(format: u32, sample_rate: u32) -> String {
        let label = match format {
            0 => "Ogg Vorbis 96 kbps",
            1 => "Ogg Vorbis 160 kbps",
            2 => "Ogg Vorbis 320 kbps",
            16 => "FLAC 16-bit",
            22 => "FLAC 24-bit",
            100 => "Local file",
            101 => "Spotify DJ",
            _ => "Audio",
        };
        if sample_rate > 0 {
            format!("{} · {:.1} kHz", label, sample_rate as f32 / 1000.0)
        } else {
            label.to_string()
        }
    }

    fn play_stream(&mut self, track: Track, format: u32, audio: StreamDecoder) {
        let sample_rate = audio.sample_rate();
        let output = AudioOutput::play_decoder(
            audio, track.duration_ms, self.output.as_deref(), self.eq.clone(), self.state.volume, &stream_title(&track),
        );
        self.start_output(output, track.duration_ms, format, sample_rate);
    }

    fn start_output(&mut self, output: Result<AudioOutput, String>, duration_ms: u64, format: u32, sample_rate: u32) {
        let player = match output {
            Ok(p) => p,
            Err(e) => {
                self.fail(format!("Audio output error: {e}"));
                return;
            }
        };
        let paused = std::mem::take(&mut self.pending_paused);
        if paused {
            player.pause();
        }
        let duration_ms = if duration_ms == 0 { player.total_ms() } else { duration_ms };
        let shown_ms = self
            .state
            .now_playing
            .as_ref()
            .map(|track| self.display_duration(track, duration_ms))
            .filter(|ms| *ms > 0)
            .unwrap_or(duration_ms);
        self.auto_skips = 0;
        self.state.audio_loading = false;
        self.state.playing = !paused;
        self.state.paused = paused;
        self.state.position_ms = 0;
        self.state.duration_ms = shown_ms;
        // Actual playable outputs share the existing seek API, regardless of source.
        // Spoken DJ transitions are not tracks, and unknown/short durations cannot form A/B.
        self.state.ab_repeat_available = self.state.ab_output_available(duration_ms);
        self.state.format_label = Self::audio_format_label(format, sample_rate);
        self.state.stream_format = Some(format);
        self.state.sample_rate = sample_rate;
        self.state.audio_backend = player.backend();
        self.state.error = None;
        if let Some((at, base, uri)) = self.transfer_sync.take() {
            if self.state.now_playing.as_ref().is_some_and(|t| t.uri == uri)
                && self.pending_seek.unwrap_or(0) == base
            {
                self.pending_seek = Some(
                    base.saturating_add(at.elapsed().as_millis() as u64)
                        .min(duration_ms),
                );
            }
        }
        if let Some(ms) = self.pending_seek.take() {
            let target = ms.min(duration_ms);
            let _ = player.seek_ms(target);
            self.state.position_ms = target;
        }
        self.publish();
        self.player = Some(player);
        self.run_active(duration_ms);
        self.end_blend();
    }

    fn begin_track(&mut self, track: Track) -> Track {
        self.state.playback_generation = self.state.playback_generation.wrapping_add(1);
        self.state.ab_repeat_available = false;
        self.state.ab_repeat.clear();
        self.dj_levels.clear();
        self.state.dj_level = 0.;
        self.state.now_playing = Some(track.clone());
        self.state.audio_loading = true;
        self.state.playing = false;
        self.state.paused = false;
        self.state.position_ms = self.pending_seek.unwrap_or_default().min(track.duration_ms);
        self.state.duration_ms = self.display_duration(&track, track.duration_ms);
        self.state.error = None;
        self.state.format_label.clear();
        self.state.stream_format = None;
        self.state.sample_rate = 0;
        self.stop_requested = false;
        self.publish();
        track
    }

    /// Drains commands while a track is loading. Returns `true` if the current
    /// load was superseded by a new playback request or a stop.
    fn drain_during_load(&mut self) -> bool {
        let mut interrupted = false;
        // The track that was paused before it started.
        let mut held: Option<Track> = None;
        while let Ok(cmd) = self.rx.try_recv() {
            self.before_command(&cmd);
            match cmd {
                PlayerCommand::PlayContext {
                    label,
                    uri,
                    tracks,
                    start,
                } => {
                    self.queue.set_context(label, uri, tracks, start);
                    self.autoplay = None;
                    self.autoplay_suppress = None;
                    self.auto_skips = 0;
                    self.pending_auto = false;
                    self.sync_queue_state();
                    if let Some(t) = self.queue.current_track() {
                        self.pending = Some(t);
                        self.pending_seek = None;
                        interrupted = true;
                    }
                }
                PlayerCommand::PlayTrack(t) => {
                    self.queue.set_single(t.clone());
                    self.autoplay = None;
                    self.autoplay_suppress = None;
                    self.auto_skips = 0;
                    self.pending_auto = false;
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_seek = None;
                    interrupted = true;
                }
                PlayerCommand::Next => {
                    if let Some(t) = self.queue.next_track(false) {
                        self.sync_queue_state();
                        self.pending = Some(t);
                        self.pending_seek = None;
                        self.auto_skips = 0;
                        self.pending_auto = false;
                        interrupted = true;
                    } else {
                        self.empty_next();
                    }
                }
                PlayerCommand::Previous => {
                    if let Some(t) = self.queue.previous_track() {
                        self.sync_queue_state();
                        self.pending = Some(t);
                        self.pending_seek = None;
                        self.auto_skips = 0;
                        self.pending_auto = false;
                        interrupted = true;
                    }
                }
                PlayerCommand::PlayUpcoming(i) => {
                    if let Some(t) = self.queue.select_upcoming(i) {
                        self.sync_queue_state();
                        self.pending = Some(t);
                        self.pending_seek = None;
                        self.auto_skips = 0;
                        self.pending_auto = false;
                        interrupted = true;
                    }
                }
                // Pausing a track that has not started yet keeps it from
                // starting; pressing again continues.
                PlayerCommand::TogglePause | PlayerCommand::SetPaused(false)
                    if held.is_some() =>
                {
                    self.pending = held.take();
                    self.pending_auto = false;
                    self.state.paused = false;
                    self.state.audio_loading = true;
                }
                cmd @ PlayerCommand::Transfer { .. } => {
                    self.apply_meta_command(cmd);
                    interrupted = true;
                }
                PlayerCommand::ReloadAudio => {
                    // Drop the old quality's download and start this track again.
                    if let Some(t) = self.queue.current_track().or_else(|| self.state.now_playing.clone()) {
                        self.pending_paused = self.state.paused;
                        self.pending = Some(t);
                        self.pending_auto = false;
                        self.auto_skips = 0;
                        self.release_load(None);
                        self.loader.cancel_all();
                        interrupted = true;
                    }
                }
                PlayerCommand::TogglePause | PlayerCommand::SetPaused(true) => {
                    held = self.pending.take().or_else(|| self.state.now_playing.clone());
                    self.state.now_playing = held.clone();
                    self.state.duration_ms = held.as_ref().map_or(0, |t| t.duration_ms);
                    self.state.playing = false;
                    self.state.paused = true;
                    self.state.audio_loading = false;
                    self.state.position_ms = self.pending_seek.unwrap_or_default();
                    interrupted = true;
                }
                PlayerCommand::Stop => {
                    self.pending = None;
                    self.pending_seek = None;
                    self.autoplay = None;
                    self.state.audio_loading = false;
                    self.state.playing = false;
                    self.state.paused = false;
                    self.stop_requested = true;
                    self.publish();
                    interrupted = true;
                }
                PlayerCommand::SeekMs(ms) => {
                    self.pending_seek = Some(ms);
                }
                other => {
                    self.apply_meta_command(other);
                }
            }
        }
        if interrupted {
            self.publish();
        }
        interrupted
    }

    /// Applies commands that don't need an active audio stream. Returns true if
    /// the command changed playback context / requested a new track.
    fn apply_meta_command(&mut self, cmd: PlayerCommand) -> bool {
        if !matches!(&cmd, PlayerCommand::Transfer { .. }) {
            self.transfer_sync = None;
        }
        match cmd {
            PlayerCommand::PreviewMix { songs, blend } => self.cue_preview(songs, blend, true),
            PlayerCommand::EditMix { context_uri, songs, blend, audition } => {
                self.edit_mix(context_uri, songs, blend, audition);
            }
            PlayerCommand::StopMixPreview => self.stop_preview(),
            PlayerCommand::HoldMixPreview => self.hold_preview(),
            PlayerCommand::Prefetch(uri) => self.prefetch_uri(&uri),
            PlayerCommand::SkipDjSpeech(skip) => {
                self.queue.skip_dj_speech = skip;
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::AppendDj { revision, tracks } => {
                if self.queue.revision != revision || self.queue.before_dj.is_none() {
                    return false;
                }
                self.queue.append_dj(revision, tracks);
                self.sync_queue_state();
                self.publish();
                if self.player.is_none() && self.pending.is_none() && !self.state.paused
                    && !self.state.audio_loading && self.state.duration_ms > 0
                    && self.state.position_ms >= self.state.duration_ms {
                    return self.apply_meta_command(PlayerCommand::Next);
                }
            }
            PlayerCommand::ToggleShuffle | PlayerCommand::SetShuffle(_)
            | PlayerCommand::SetRepeat(_) | PlayerCommand::CycleRepeat | PlayerCommand::SetAutoAdvance(_)
                if self.queue.before_dj.is_some() => {}
            PlayerCommand::SetBlockedArtists(artists) => {
                self.queue.set_blocked_artists(artists);
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::SetVolume(v) => {
                self.state.volume = v.clamp(0.0, 1.5);
                self.publish();
            }
            PlayerCommand::SetEqualizer { enabled, gains } => {
                self.eq.set(enabled, &gains);
            }
            PlayerCommand::ToggleShuffle => {
                self.queue.toggle_shuffle();
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::SetShuffle(on) => {
                self.queue.set_shuffle(on);
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::CycleRepeat => {
                self.queue.cycle_repeat();
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::SetRepeat(mode) => {
                self.queue.repeat = mode;
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::ClearQueue => {
                self.queue.up_next.clear();
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::SetOutput(id) => {
                if self.output == id { return false; }
                self.output = id;
                if let Some(stream) = self.player.take() {
                    self.pending_seek = Some(stream.position_ms());
                    stream.fade_out(Duration::from_millis(120));
                    if self.state.playing {
                        self.pending = self.state.now_playing.clone();
                        self.pending_auto = false;
                    }
                    return true;
                }
            }
            PlayerCommand::SetMix { context_uri, mut blends } => {
                // NaN equals nothing, so it would look like a change all the time.
                blends.values_mut().filter(|b| b.speed.is_nan()).for_each(|b| b.speed = 1.);
                self.queue.mix_context = context_uri;
                self.queue.blends = blends;
                if self.refresh_duration() {
                    self.publish();
                }
            }
            PlayerCommand::SetAutoAdvance(on) => {
                self.queue.auto_advance = on;
                self.state.auto_advance = on;
                self.refresh_duration();
                self.publish();
            }
            PlayerCommand::AddToQueue(t) => {
                self.queue.add_to_queue(t);
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::PlayNext(t) => {
                self.queue.play_next(t);
                self.sync_queue_state();
                self.publish();
            }
            PlayerCommand::PlayContext {
                label,
                uri,
                tracks,
                start,
            } => {
                self.queue.set_context(label, uri, tracks, start);
                self.autoplay = None;
                self.autoplay_suppress = None;
                self.auto_skips = 0;
                self.pending_auto = false;
                self.sync_queue_state();
                self.pending = self.queue.current_track();
                self.pending_seek = None;
                return true;
            }
            PlayerCommand::PlayTrack(t) => {
                self.queue.set_single(t.clone());
                self.autoplay = None;
                self.autoplay_suppress = None;
                self.auto_skips = 0;
                self.pending_auto = false;
                self.sync_queue_state();
                self.pending = Some(t);
                self.pending_seek = None;
                return true;
            }
            PlayerCommand::Next => {
                if let Some(t) = self.queue.next_track(false) {
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_seek = None;
                    self.auto_skips = 0;
                    self.pending_auto = false;
                    return true;
                }
            }
            PlayerCommand::Previous => {
                if let Some(t) = self.queue.previous_track() {
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_seek = None;
                    self.auto_skips = 0;
                    self.pending_auto = false;
                    return true;
                }
            }
            PlayerCommand::PlayUpcoming(i) => {
                if let Some(t) = self.queue.select_upcoming(i) {
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_seek = None;
                    self.auto_skips = 0;
                    self.pending_auto = false;
                    return true;
                }
            }
            PlayerCommand::MoveUpcoming { from, to } => {
                if self.queue.move_upcoming(from, to) {
                    self.sync_queue_state();
                    self.publish();
                }
            }
            PlayerCommand::Stop => {
                self.pending = None;
                self.pending_seek = None;
                self.autoplay = None;
                self.stop_requested = true;
                self.state.ab_repeat_available = false;
                self.state.ab_repeat.clear();
                self.state.playing = false;
                self.state.paused = false;
                self.state.audio_loading = false;
                self.state.position_ms = 0;
                self.publish();
            }
            PlayerCommand::SetPaused(false) if !self.state.playing && !self.state.audio_loading => {
                self.pending = self.state.now_playing.clone();
                self.pending_auto = false;
                return self.pending.is_some();
            }
            PlayerCommand::TogglePause | PlayerCommand::SetPaused(_) => {
                // Handled by the active/idle loops.
            }
            PlayerCommand::ReloadAudio => {}
            PlayerCommand::SeekMs(_) | PlayerCommand::SetAbRepeat { .. } => {}
            PlayerCommand::Transfer { label, uri, tracks, index, position_ms, paused } => {
                if tracks.is_empty() {
                    return false;
                }
                self.state.playing = false;
                self.state.paused = paused;
                self.state.audio_loading = !paused;
                self.state.error = None;
                self.state.format_label.clear();
                self.state.stream_format = None;
                self.state.sample_rate = 0;
                self.apply_meta_command(PlayerCommand::Restore {
                    label, uri, tracks, index, position_ms, volume: self.state.volume,
                });
                self.pending = if paused { None } else { self.queue.current_track() };
                if !paused {
                    if let Some(uri) = self.queue.current_track().map(|t| t.uri) {
                        self.transfer_sync = Some((Instant::now(), position_ms, uri));
                    }
                }
                return true;
            }
            PlayerCommand::Restore {
                label,
                uri,
                tracks,
                index,
                position_ms,
                volume,
            } => {
                self.queue.set_context(label, uri, tracks, index);
                self.queue.up_next.clear();
                self.autoplay = None;
                self.autoplay_suppress = None;
                self.auto_skips = 0;
                self.pending_auto = false;
                self.state.volume = volume.clamp(0.0, 1.5);
                self.state.position_ms = position_ms;
                self.state.now_playing = self.queue.current_track();
                self.state.duration_ms = self.state.now_playing.as_ref().map_or(0, |t| {
                    let full = if t.duration_ms == 0 { self.player.as_ref().map_or(0, |p| p.total_ms()) } else { t.duration_ms };
                    self.display_duration(t, full)
                });
                self.state.ab_repeat_available = false;
                self.state.ab_repeat.clear();
                self.refresh_duration();
                self.state.playback_generation = self.state.playback_generation.wrapping_add(1);
                self.pending_seek = (position_ms > 0).then_some(position_ms);
                self.sync_queue_state();
                self.publish();
            }
        }
        false
    }

    fn play_audio(&mut self, track: Track, format: u32, mut audio: DecodedAudio) {
        // Level DJ narration before master volume, outside music EQ/effects.
        level_narration(&mut audio.samples);
        let output = AudioOutput::play_owned(audio.samples, audio.sample_rate, audio.channels,
            self.output.as_deref(), Arc::new(EqShared::new()), self.state.volume, &stream_title(&track));
        self.start_output(output, track.duration_ms, format, audio.sample_rate);
    }

    fn run_active(&mut self, mut duration_ms: u64) {
        let mut warmed = false;
        // Stall watchdog state: last seen position and when it last moved.
        // `advanced` arms the watchdog only after playback demonstrably
        // moved, so start-of-track buffering and seeks cannot trip it.
        let mut stall_pos: Option<u64> = None;
        let mut stall_since = Instant::now();
        let mut stall_advanced = false;
        let mut stall_buffering = false;
        loop {
            // Drain pending commands.
            loop {
                let cmd = match self.rx.try_recv() {
                    Ok(cmd) => cmd,
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => {
                        self.stop_preview();
                        self.fade_player();
                        return;
                    }
                };
                self.before_command(&cmd);
                if self.follow_blend() {
                    duration_ms = self
                        .state
                        .now_playing
                        .as_ref()
                        .map_or(duration_ms, |t| if t.duration_ms > 0 { t.duration_ms } else { self.player.as_ref().map_or(duration_ms, |p| p.total_ms()) });
                    warmed = false;
                }
                match cmd {
                    PlayerCommand::SetPaused(paused) => {
                        if let Some(player) = self.player.as_ref() {
                            if paused { player.pause(); } else { player.resume(); }
                            self.state.paused = paused;
                            self.state.playing = !paused;
                            self.publish();
                        }
                    }
                    PlayerCommand::TogglePause => {
                        let toggled = if let Some(player) = self.player.as_ref() {
                            Some(player.toggle_pause())
                        } else {
                            None
                        };
                        if let Some(running) = toggled {
                            self.state.paused = !running;
                            self.state.playing = running;
                            self.publish();
                        }
                    }
                    PlayerCommand::SetVolume(v) => {
                        self.state.volume = v.clamp(0.0, 1.5);
                        if let Some(player) = self.player.as_ref() {
                            player.set_volume(self.state.volume);
                        }
                        self.publish();
                    }
                    PlayerCommand::SetAbRepeat { generation, action } => {
                        if generation == self.state.playback_generation && self.state.ab_repeat_available {
                            if let Some(player) = self.player.as_ref() {
                                let position = player.position_ms();
                                if self.state.ab_repeat.apply(action, position, duration_ms) {
                                    // Apply B immediately, even while paused. Don't toggle playback.
                                    if let Some((start, _)) = self.state.ab_repeat.bounds() {
                                        if player.seek_ms(start).is_ok() {
                                            self.state.position_ms = start;
                                        } else {
                                            self.state.ab_repeat.clear();
                                        }
                                    }
                                    self.refresh_duration();
                                    self.publish();
                                }
                            }
                        }
                    }
                    PlayerCommand::SeekMs(ms) => {
                        let target = self.state.ab_repeat.seek_target(ms.min(self.state.duration_ms).min(duration_ms));
                        if target == self.state.duration_ms && target < duration_ms && self.state.ab_repeat == AbRepeat::Off {
                            if let Some((_, blend)) = self.state.now_playing.as_ref().and_then(|t| self.queue.next_blend(t)) {
                                if let Some(next) = self.queue.next_track(true) {
                                    self.pending = Some(next);
                                    self.pending_seek = Some(blend.enter_ms);
                                    self.sync_queue_state();
                                    self.fade_player();
                                    return;
                                }
                            }
                        }
                        if let Some(player) = self.player.as_ref() {
                            if player.seek_ms(target).is_err() && self.state.ab_repeat != AbRepeat::Off {
                                self.state.ab_repeat.clear();
                                self.refresh_duration();
                                self.publish();
                                continue;
                            }
                        }
                        self.state.position_ms = target;
                        self.publish();
                    }
                    PlayerCommand::Stop => {
                        self.stop_requested = true;
                        self.pending_paused = false;
                        self.autoplay = None;
                        self.state.playing = false;
                        self.state.paused = false;
                        self.state.audio_loading = false;
                        self.state.position_ms = 0;
                        self.state.format_label.clear();
                        self.state.stream_format = None;
                        self.state.sample_rate = 0;
                        self.state.ab_repeat_available = false;
                        self.state.ab_repeat.clear();
                        self.publish();
                        self.fade_player();
                        self.release_load(None);
                        return;
                    }
                    PlayerCommand::ReloadAudio => {
                        if let Some(player) = self.player.as_ref() {
                            self.pending_seek = Some(player.position_ms());
                            self.pending_paused = self.state.paused;
                            self.pending = self.queue.current_track().or_else(|| self.state.now_playing.clone());
                            self.pending_auto = false;
                            self.auto_skips = 0;
                            self.release_load(None);
                            self.loader.cancel_all();
                            self.fade_player();
                            return;
                        }
                    }
                    PlayerCommand::Next => {
                        if let Some(t) = self.queue.next_track(false) {
                            self.sync_queue_state();
                            self.pending = Some(t);
                            self.pending_seek = None;
                            self.auto_skips = 0;
                            self.pending_auto = false;
                            self.fade_player();
                            return;
                        } else if self.next_from_autoplay() {
                            return;
                        }
                    }
                    PlayerCommand::Previous => {
                        self.state.ab_repeat.clear();
                        let pos = self
                            .player
                            .as_ref()
                            .map(|p| p.position_ms())
                            .unwrap_or(0);
                        if pos > 3000 {
                            if let Some(player) = self.player.as_ref() {
                                let _ = player.seek_ms(0);
                            }
                            self.state.position_ms = 0;
                            self.publish();
                        } else if let Some(t) = self.queue.previous_track() {
                            self.sync_queue_state();
                            self.pending = Some(t);
                            self.pending_seek = None;
                            self.auto_skips = 0;
                            self.pending_auto = false;
                            self.fade_player();
                            return;
                        } else {
                            if let Some(player) = self.player.as_ref() {
                                let _ = player.seek_ms(0);
                            }
                            self.state.position_ms = 0;
                            self.publish();
                        }
                    }
                    other => {
                        let changes_track = self.apply_meta_command(other);
                        if changes_track {
                            self.fade_player();
                            return;
                        }
                    }
                }
            }
            if self.stop_requested || self.pending.is_some() {
                self.fade_player();
                return;
            }
            if self.preview_tick() && self.preview.as_ref().is_some_and(|p| p.running) {
                // The preview holds the main output; that is not a stall.
                stall_since = Instant::now();
                std::thread::sleep(Duration::from_millis(20));
                continue;
            }
            self.absorb_autoplay();
            self.maybe_prefetch_autoplay();
            let Some(player) = self.player.as_ref() else {
                return;
            };
            let mut pos = player.position_ms();
            if self.follow_blend() {
                duration_ms = self
                    .state
                    .now_playing
                    .as_ref()
                    .map_or(duration_ms, |t| if t.duration_ms > 0 { t.duration_ms } else { self.player.as_ref().map_or(duration_ms, |p| p.total_ms()) });
                warmed = false;
                stall_pos = None;
                stall_advanced = false;
                pos = self.state.position_ms;
            }
            self.prepare_blend(pos);
            let Some(player) = self.player.as_ref() else {
                return;
            };
            // Open the output again at the same place: now, or on the next press of play.
            if player.is_lost() {
                self.reopen_output(pos);
                return;
            }
            let finished = player.is_finished();
            // Stall watchdog: playing, but the position has not moved.
            // A seek also moves the position, so it resets the timer; a
            // pause stops the clock entirely.
            if stall_pos != Some(pos) {
                if stall_pos.is_some() {
                    stall_advanced = true;
                }
                stall_pos = Some(pos);
                stall_since = Instant::now();
                if stall_buffering {
                    stall_buffering = false;
                    self.state.audio_loading = false;
                    self.publish();
                }
            }
            if !finished {
                match stall_action(
                    self.state.playing,
                    self.state.paused,
                    self.state.audio_loading && !stall_buffering,
                    self.state.mixing,
                    stall_advanced,
                    stall_since.elapsed(),
                ) {
                    StallAction::Recover => {
                        self.recover_stream(
                            pos,
                            "Playback error: the stream stalled".into(),
                        );
                        return;
                    }
                    StallAction::Buffering if !stall_buffering => {
                        stall_buffering = true;
                        self.state.audio_loading = true;
                        self.publish();
                    }
                    _ => {}
                }
                if self.state.paused || !self.state.playing {
                    stall_since = Instant::now();
                }
            }
            if self.state.ab_repeat != AbRepeat::Off && player.stream_error().is_some() {
                self.state.ab_repeat.clear();
                self.state.ab_repeat_available = false;
                if let Some(shown) = self.shown_duration() {
                    self.state.duration_ms = shown;
                }
                self.publish();
            }
            if let Some(target) = self.state.ab_repeat.loop_target(pos, duration_ms, self.state.is_playing(), finished) {
                if player.stream_error().is_none() && player.seek_ms(target).is_ok() {
                    player.resume();
                    self.state.position_ms = target;
                    self.publish();
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                // Failed loop seeks must not trap the player in a retry cycle.
                self.state.ab_repeat.clear();
                if let Some(shown) = self.shown_duration() {
                    self.state.duration_ms = shown;
                }
                self.publish();
            }
            if finished {
                if let Some(error) = player.stream_error() {
                    let interrupted = self.active.as_ref().and_then(|l| l.interrupted());
                    // A broken stream or cache file must not keep downloading.
                    self.release_load(None);
                    let error = match interrupted {
                        Some(reason) => format!("Playback error: {reason}"),
                        None => {
                            // Do not play the same broken file again next time.
                            if let Some(track) = &self.state.now_playing {
                                self.cache.remove(&track.uri);
                                self.cache.remove_pin(&track.uri);
                            }
                            format!("Decode error: {error}")
                        }
                    };
                    // Retry the track at the failure position (a fresh
                    // license/CDN attempt, resuming by Range inside the
                    // download), then auto-skip, both capped by the shared
                    // stream-failure budget.
                    self.recover_stream(pos, error);
                    return;
                }
                // Repeat-one restarts in place.
                if self.queue.auto_advance && self.queue.repeat == RepeatMode::Track {
                    let _ = player.seek_ms(0);
                    player.resume();
                    self.state.position_ms = 0;
                    self.state.playing = true;
                    self.state.paused = false;
                    self.state.finished_serial = self.state.finished_serial.wrapping_add(1);
                    self.publish();
                    std::thread::sleep(Duration::from_millis(20));
                    continue;
                }
                let next = if self.queue.auto_advance {
                    self.queue.next_track(true)
                } else {
                    None
                };
                let want_autoplay =
                    next.is_none() && self.can_autoplay() && self.autoplay_seed().is_some();
                self.state.ab_repeat_available = false;
                self.state.ab_repeat.clear();
                self.state.playing = false;
                self.state.paused = false;
                self.state.position_ms = duration_ms;
                self.state.duration_ms = duration_ms;
                self.state.finished_serial = self.state.finished_serial.wrapping_add(1);
                if want_autoplay {
                    self.state.audio_loading = true;
                    self.state.format_label = "Finding more music…".into();
                    self.state.stream_format = None;
                    self.state.sample_rate = 0;
                    self.publish();
                    self.player = None;
                    self.maybe_prefetch_autoplay();
                    if let Some(tracks) = self.wait_for_autoplay() {
                        if self.stop_requested || self.pending.is_some() {
                            return;
                        }
                        if self.queue.append_autoplay(tracks) > 0 {
                            if let Some(t) = self.queue.next_track(true) {
                                self.sync_queue_state();
                                self.pending = Some(t);
                                self.pending_auto = true;
                                return;
                            }
                        }
                    }
                    if self.pending.is_some() || self.stop_requested {
                        return;
                    }
                    self.state.audio_loading = false;
                    self.state.format_label.clear();
                    self.state.stream_format = None;
                    self.state.sample_rate = 0;
                    self.publish();
                    return;
                }
                self.publish();
                if let Some(t) = next {
                    self.sync_queue_state();
                    self.pending = Some(t);
                    self.pending_auto = true;
                }
                self.player = None;
                return;
            }
            let mut changed = self.state.position_ms != pos;
            self.state.position_ms = pos;
            // If the next file was unavailable at the handover, the outgoing song continues.
            if pos > self.state.duration_ms && self.state.duration_ms < duration_ms {
                self.state.duration_ms = duration_ms;
                changed = true;
            } else if pos < self.state.duration_ms && self.state.duration_ms == duration_ms
                && !self.queue.blends.is_empty() && self.state.ab_repeat == AbRepeat::Off
            {
                if let Some((_, b)) = self.state.now_playing.as_ref().and_then(|t| self.queue.next_blend(t)) {
                    if pos <= b.leave_ms && b.leave_ms < duration_ms {
                        self.state.duration_ms = b.leave_ms.max(1);
                        changed = true;
                    }
                }
            }
            if !self.dj_levels.is_empty() {
                self.state.dj_level = self.dj_levels.get((pos / 25) as usize).copied().unwrap_or_default();
            }
            // Wait out rapid skips, then warm the next track early enough to
            // cover slower links (especially Linux/WSL) before this one ends.
            if !warmed && self.state.playing && self.queue.auto_advance
                && self.queue.repeat != RepeatMode::Track
                && (pos >= 1500 || duration_ms.saturating_sub(pos) <= 12000) {
                warmed = true;
                self.prefetch_next();
            }
            if changed {
                self.publish();
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// Continues on the device that is there now after the output was unplugged
    /// or reconfigured, while refusing to loop on a device that keeps vanishing.
    fn reopen_output(&mut self, position_ms: u64) {
        const WINDOW: Duration = Duration::from_secs(15);
        self.player = None;
        self.pending_seek = Some(position_ms);
        self.device_losses.retain(|at| at.elapsed() < WINDOW);
        self.device_losses.push(Instant::now());
        if !self.state.playing {
            // Paused: the next resume opens the output again.
            return;
        }
        if self.device_losses.len() > 4 {
            self.fail("Audio output error: the output device keeps disconnecting".into());
            return;
        }
        // Mostly it was a restart, which takes the server a moment.
        if !cfg!(test) {
            std::thread::sleep(Duration::from_secs(1));
        }
        self.pending = self.state.now_playing.clone();
        self.pending_auto = false;
    }

    fn run(mut self) {
        loop {
            // Wait for work while idle.
            if self.player.is_none() && self.pending.is_none() {
                let command = if self.preview_tick() {
                    match self.rx.recv_timeout(Duration::from_millis(20)) {
                        Ok(cmd) => cmd,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => return,
                    }
                } else {
                    let Ok(cmd) = self.rx.recv() else { return };
                    cmd
                };
                self.before_command(&command);
                match command {
                    PlayerCommand::TogglePause => {
                        if let Some(track) = self.state.now_playing.clone() {
                            self.pending = Some(track);
                        } else if let Some(track) = self.queue.current_track() {
                            self.pending = Some(track);
                        }
                        self.auto_skips = 0;
                        self.pending_auto = false;
                        continue;
                    }
                    PlayerCommand::SeekMs(ms) if self.state.paused => {
                        self.state.position_ms = ms.min(self.state.duration_ms);
                        self.pending_seek = Some(self.state.position_ms);
                        self.publish();
                        continue;
                    }
                    PlayerCommand::SeekMs(ms) => {
                        // If a track is loaded but currently idle (e.g. finished),
                        // restart it from the requested position.
                        if let Some(track) = self.state.now_playing.clone() {
                            self.pending = Some(track);
                            self.pending_seek = Some(ms);
                        }
                        self.auto_skips = 0;
                        self.pending_auto = false;
                        continue;
                    }
                    PlayerCommand::ReloadAudio => {
                        // A paused track may still be loading. Start it again
                        // for the new quality and stay paused where it was.
                        if self.state.paused {
                            if let Some(track) = self.queue.current_track().or_else(|| self.state.now_playing.clone()) {
                                self.pending_seek = Some(self.pending_seek.unwrap_or(self.state.position_ms));
                                self.pending_paused = true;
                                self.pending = Some(track);
                                self.pending_auto = false;
                                self.auto_skips = 0;
                                self.release_load(None);
                                self.loader.cancel_all();
                                continue;
                            }
                        }
                        continue;
                    }
                    PlayerCommand::Next => {
                        // Advance the existing queue first; only ask autoplay for
                        // a continuation when the queue is exhausted.
                        let changes = self.apply_meta_command(PlayerCommand::Next);
                        if !changes {
                            let _ = self.next_from_autoplay();
                        }
                        continue;
                    }
                    cmd => {
                        let changes = self.apply_meta_command(cmd);
                        if !changes && self.pending.is_none() {
                            continue;
                        }
                    }
                }
            }
            // Start pending tracks; commands received during loading can queue
            // another pending track.
            while let Some(track) = self.pending.take() {
                self.stop_requested = false;
                self.start_pending(track);
            }
        }
    }
}

fn level_narration(samples: &mut [f32]) {
    // One gain per clip avoids pumping between words. Target -16 dBFS RMS,
    // with at most +12 dB of boost for very quiet recordings.
    const TARGET: f32 = 0.1585;
    let energy = samples.iter().map(|s| f64::from(*s).powi(2)).sum::<f64>();
    if energy == 0.0 {
        return;
    }
    let rms = (energy / samples.len() as f64).sqrt() as f32;
    if rms >= TARGET {
        return;
    }
    let gain = (TARGET / rms).min(4.0);
    for sample in samples {
        let x = *sample * gain;
        // Soft-limit only the peaks above 80% of full scale.
        *sample = if x.abs() > 0.8 {
            x.signum() * (0.8 + 0.2 * ((x.abs() - 0.8) / 0.2).tanh())
        } else {
            x
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustify_core::catalog::Track;

    #[test]
    fn narration_levels_quiet_clips_and_limits_peaks() {
        let mut speech = [0.08, -0.08];
        level_narration(&mut speech);
        assert!((speech[0] - 0.1585).abs() < 1e-5);
        assert_eq!(speech[0], -speech[1]);

        let mut quiet = [0.01; 1024];
        quiet[0] = -0.75;
        level_narration(&mut quiet);
        assert_eq!(quiet[1], 0.04);
        assert!((-1.0..-0.8).contains(&quiet[0]));
    }

    #[test]
    fn narration_preserves_silence_and_loud_clips() {
        level_narration(&mut []);
        for mut clip in [[0.0; 2], [0.95, -0.3]] {
            let original = clip;
            level_narration(&mut clip);
            assert_eq!(clip, original);
        }
    }

    fn track(id: &str) -> Track {
        Track {
            uri: format!("spotify:track:{id}"),
            title: id.into(),
            artist_names: "Artist".into(),
            playable: true,
            ..Default::default()
        }
    }

    fn artist_track(id: &str, artist: &str) -> Track {
        let mut t = track(id);
        t.artists = vec![rustify_core::catalog::ArtistRef {
            uri: format!("spotify:artist:{artist}"),
            name: artist.into(),
        }];
        t
    }

    #[test]
    fn blocked_artists_are_skipped_everywhere() {
        let mut q = QueueModel::new();
        q.set_blocked_artists(vec!["spotify:artist:a".into()]);
        let tracks = vec![
            artist_track("1", "a"),
            artist_track("2", "b"),
            artist_track("3", "a"),
            artist_track("4", "c"),
        ];
        q.set_context("Mix".into(), "spotify:playlist:1".into(), tracks, 1);
        q.add_to_queue(artist_track("q1", "a"));
        q.add_to_queue(artist_track("q2", "c"));
        let up: Vec<_> = q.upcoming(10).into_iter().map(|u| u.track.title).collect();
        assert_eq!(up, ["q2", "4"]);
        assert_eq!(q.next_track(true).unwrap().title, "q2");
        assert_eq!(q.next_track(true).unwrap().title, "4");
        assert!(q.next_track(true).is_none());
        assert_eq!(q.previous_track().unwrap().title, "2");
        assert!(q.previous_track().is_none());
        q.set_single(artist_track("5", "b"));
        assert_eq!(q.append_autoplay(vec![artist_track("x", "a"), artist_track("y", "b")]), 1);
        assert_eq!(q.next_track(true).unwrap().title, "y");
        q.set_blocked_artists(vec![]);
        q.set_context("Mix".into(), "spotify:playlist:1".into(), vec![artist_track("1", "a"), artist_track("2", "b")], 0);
        assert_eq!(q.next_track(true).unwrap().title, "2");
    }

    #[test]
    fn dj_auto_skip_applies_to_start_paging_and_rewind() {
        let mut q = QueueModel::new();
        let mut voice = track("intro");
        voice.narration = Some(rustify_core::dj::Clip::from_mp3(vec![], "Hello".into()));
        q.skip_dj_speech = true;
        let set = vec![voice.clone(), voice.clone(), track("a")];
        q.set_context("DJ".into(), rustify_core::dj::URI.into(), set.clone(), 0);
        let old = q.revision;
        q.set_context("DJ".into(), rustify_core::dj::URI.into(), set, 0);
        q.append_dj(old, vec![track("stale")]);
        assert_eq!(q.current_track().unwrap().title, "a");
        assert!(q.previous_track().is_none());
        q.append_dj(q.revision, vec![voice, track("b")]);
        assert_eq!(q.upcoming(10).len(), 1);
        assert_eq!(q.next_track(true).unwrap().title, "b");
        assert_eq!(q.previous_track().unwrap().title, "a");
        q.skip_dj_speech = false;
        assert_eq!(q.next_track(true).unwrap().title, "intro");
    }

    #[test]
    fn dj_pages_keep_order_and_restore_playback_options() {
        let mut q = QueueModel::new();
        q.repeat = RepeatMode::Track;
        q.set_shuffle(true);
        q.auto_advance = false;
        q.set_context("DJ".into(), rustify_core::dj::URI.into(), vec![track("speech"), track("a")], 0);
        assert!(q.auto_advance && !q.shuffle);
        assert_eq!(q.repeat, RepeatMode::Off);
        let revision = q.revision;
        q.append_dj(revision, vec![track("b")]);
        q.append_dj(revision, vec![track("stale")]);
        assert_eq!(q.current_track().unwrap().title, "speech");
        assert_eq!(q.select_upcoming(0).unwrap().title, "a");
        assert_eq!(q.next_track(true).unwrap().title, "b");
        assert!(q.next_track(true).is_none());
        q.set_single(track("other"));
        q.append_dj(q.revision, vec![track("stale")]);
        assert_eq!(q.context_tracks.len(), 1);
        assert!(q.shuffle && !q.auto_advance);
        assert_eq!(q.repeat, RepeatMode::Track);
    }

    #[test]
    fn stall_watchdog_only_fires_on_frozen_playback() {
        let playing = |frozen| stall_action(true, false, false, false, true, frozen);
        assert_eq!(playing(Duration::from_millis(500)), StallAction::None);
        assert_eq!(playing(STALL_BUFFERING_AFTER), StallAction::Buffering);
        assert_eq!(playing(STALL_RECOVER_AFTER), StallAction::Recover);
        assert_eq!(playing(Duration::from_secs(60)), StallAction::Recover);
        // Paused, loading, mixing, not playing, or never advanced: no stall.
        let frozen = Duration::from_secs(60);
        assert_eq!(stall_action(true, true, false, false, true, frozen), StallAction::None);
        assert_eq!(stall_action(true, false, true, false, true, frozen), StallAction::None);
        assert_eq!(stall_action(true, false, false, true, true, frozen), StallAction::None);
        assert_eq!(stall_action(false, false, false, false, true, frozen), StallAction::None);
        assert_eq!(stall_action(true, false, false, false, false, frozen), StallAction::None);
    }

    #[test]
    fn license_restricted_is_only_403() {
        let status = |code| SpotifyError::Status {
            status: code,
            body: String::new(),
        };
        assert!(license_restricted(&status(403)));
        assert!(!license_restricted(&status(401)));
        assert!(!license_restricted(&status(429)));
        assert!(!license_restricted(&SpotifyError::MissingToken));
    }

    #[test]
    fn context_next_previous_and_repeat() {
        let mut q = QueueModel::new();
        let tracks: Vec<Track> = (0..3).map(|i| track(&i.to_string())).collect();
        q.set_context("ctx".into(), "spotify:playlist:p".into(), tracks, 0);
        assert_eq!(q.next_track(true).unwrap().uri, "spotify:track:1");
        assert_eq!(q.next_track(true).unwrap().uri, "spotify:track:2");
        assert!(q.next_track(true).is_none());
        q.repeat = RepeatMode::Context;
        assert_eq!(q.next_track(true).unwrap().uri, "spotify:track:0");
        assert_eq!(q.previous_track().unwrap().uri, "spotify:track:2");
        assert_eq!(q.previous_track().unwrap().uri, "spotify:track:1");
        let up = q.upcoming(10);
        assert_eq!(up.len(), 3);
        assert_eq!(up[0].track.uri, "spotify:track:2");
        assert_eq!(up[1].track.uri, "spotify:track:0");
        assert_eq!(up[2].track.uri, "spotify:track:1");
    }

    #[test]
    fn user_queue_wins_over_context() {
        let mut q = QueueModel::new();
        q.set_context("ctx".into(), "c".into(), vec![track("a"), track("b")], 0);
        q.play_next(track("q1"));
        q.add_to_queue(track("q2"));
        let up = q.upcoming(10);
        assert_eq!(up[0].track.title, "q1");
        assert_eq!(up[1].track.title, "q2");
        assert_eq!(up[2].track.title, "b");
        assert_eq!(q.next_track(true).unwrap().title, "q1");
        assert_eq!(q.next_track(true).unwrap().title, "q2");
        assert_eq!(q.next_track(true).unwrap().title, "b");
        assert_eq!(q.context_index, 1);
    }

    #[test]
    fn shuffle_visits_every_track_once() {
        let mut q = QueueModel::new();
        q.set_shuffle(true);
        let tracks: Vec<Track> = (0..8).map(|i| track(&i.to_string())).collect();
        q.set_context("ctx".into(), "c".into(), tracks, 3);
        let mut seen = vec![3usize];
        for _ in 0..7 {
            let t = q.next_track(true).unwrap();
            let idx: usize = t.title.parse().unwrap();
            assert!(!seen.contains(&idx), "duplicate {idx}");
            seen.push(idx);
        }
        assert!(q.next_track(true).is_none());
        seen.sort();
        assert_eq!(seen, (0..8).collect::<Vec<_>>());
    }

    #[test]
    fn select_upcoming_user_and_context() {
        let mut q = QueueModel::new();
        q.set_context("ctx".into(), "c".into(), vec![track("a"), track("b"), track("c")], 0);
        q.add_to_queue(track("u"));
        let up = q.upcoming(10);
        assert_eq!(up.len(), 3); // u, b, c (context index 0 => next b)
        let picked = q.select_upcoming(0).unwrap();
        assert_eq!(picked.title, "u");
        assert!(q.up_next.is_empty());
        let picked = q.select_upcoming(1).unwrap(); // after removal upcoming = b, c
        assert_eq!(picked.title, "c");
        assert_eq!(q.context_index, 2);
    }

    #[test]
    fn autoplay_continues_after_context_end() {
        let mut q = QueueModel::new();
        q.set_context("ctx".into(), "spotify:playlist:p".into(), vec![track("a"), track("b")], 0);
        assert_eq!(q.next_track(true).unwrap().title, "b");
        assert!(q.next_track(true).is_none());
        assert_eq!(q.append_autoplay(vec![track("x"), track("y")]), 2);
        assert_eq!(q.append_autoplay(vec![track("x"), track("z")]), 1);
        let up = q.upcoming(10);
        assert_eq!(up.len(), 3);
        assert_eq!(up[0].track.title, "x");
        assert!(matches!(up[0].source, UpcomingSource::Autoplay(0)));
        assert_eq!(q.next_track(true).unwrap().title, "x");
        assert_eq!(q.current_track().unwrap().title, "x");
        assert_eq!(q.next_track(true).unwrap().title, "y");
        assert_eq!(q.previous_track().unwrap().title, "x");
        assert_eq!(q.previous_track().unwrap().title, "b");
        assert_eq!(q.current_track().unwrap().title, "b");
        assert_eq!(q.next_track(true).unwrap().title, "x");
        assert_eq!(q.next_track(true).unwrap().title, "y");
        assert_eq!(q.next_track(true).unwrap().title, "z");
        assert!(q.next_track(true).is_none());
    }

    #[test]
    fn shuffle_then_autoplay_keeps_context_order_intact() {
        let mut q = QueueModel::new();
        q.set_shuffle(true);
        let tracks: Vec<Track> = (0..4).map(|i| track(&i.to_string())).collect();
        q.set_context("ctx".into(), "spotify:playlist:p".into(), tracks, 0);
        for _ in 0..3 {
            assert!(q.next_track(true).is_some());
        }
        assert!(q.next_track(true).is_none());
        assert_eq!(q.append_autoplay(vec![track("x"), track("y")]), 2);
        let up = q.upcoming(10);
        assert_eq!(up.len(), 2);
        assert_eq!(up[0].track.title, "x");
        assert!(matches!(up[0].source, UpcomingSource::Autoplay(0)));
        assert_eq!(q.next_track(true).unwrap().title, "x");
        assert_eq!(q.next_track(true).unwrap().title, "y");
        assert!(q.next_track(true).is_none());
    }

    #[test]
    fn select_upcoming_autoplay_track() {
        let mut q = QueueModel::new();
        q.set_context("ctx".into(), "spotify:playlist:p".into(), vec![track("a")], 0);
        q.append_autoplay(vec![track("x"), track("y"), track("z")]);
        let up = q.upcoming(10);
        assert_eq!(up[0].track.title, "x");
        assert_eq!(up[1].track.title, "y");
        let picked = q.select_upcoming(1).unwrap();
        assert_eq!(picked.title, "y");
        assert_eq!(q.current_track().unwrap().title, "y");
        assert_eq!(q.next_track(true).unwrap().title, "z");
        assert_eq!(q.previous_track().unwrap().title, "y");
    }
}

#[cfg(test)]
mod blends {
    use super::*;

    const CONTEXT: &str = "spotify:playlist:p";

    fn blend(leave_ms: u64) -> Blend {
        Blend {
            leave_ms, enter_ms: 500, length_ms: 800, speed: 1.,
            volume: VolumeBlend::Smooth, eq: EqBlend::None, filter: FilterBlend::None,
            ..Default::default()
        }
    }
    fn pairs(tracks: &[Track]) -> HashMap<(String, String), Blend> {
        tracks.windows(2).map(|t| ((t[0].uri.clone(), t[1].uri.clone()), blend(1500))).collect()
    }
    fn mix(tracks: &[Track]) -> PlayerCommand {
        PlayerCommand::SetMix { context_uri: CONTEXT.into(), blends: pairs(tracks) }
    }
    fn track(id: &str) -> Track {
        Track { uri: format!("spotify:track:{id}"), title: id.into(), playable: true, ..Default::default() }
    }

    #[test]
    fn a_blend_needs_auto_advance_its_context_and_a_known_pair() {
        let tracks: Vec<Track> = ["a", "b", "c", "d"].map(track).into();
        let a = tracks[0].clone();
        let queue = || {
            let mut q = QueueModel::new();
            q.set_context("Mix".into(), CONTEXT.into(), tracks.clone(), 0);
            q.mix_context = CONTEXT.into();
            q.blends = pairs(&tracks);
            q
        };
        let next = |q: &QueueModel, current: &Track| q.next_blend(current).map(|(t, _)| t.title.clone());
        let mut q = queue();
        assert_eq!(next(&q, &a).as_deref(), Some("b"));
        assert_eq!(next(&q, &tracks[1]), None, "not the current song");
        q.auto_advance = false;
        assert_eq!(next(&q, &a), None);
        q.auto_advance = true;
        q.repeat = RepeatMode::Track;
        assert_eq!(next(&q, &a), None);
        q.repeat = RepeatMode::Context;
        assert_eq!(next(&q, &a).as_deref(), Some("b"));
        q.mix_context = "spotify:playlist:other".into();
        assert_eq!(next(&q, &a), None);
        let mut q = queue();
        q.blends.clear();
        assert_eq!(next(&q, &a), None);
        let mut q = queue();
        q.play_next(track("x"));
        assert_eq!(next(&q, &a), None, "the user queue comes first");
        q.blends.insert((a.uri.clone(), "spotify:track:x".into()), blend(1500));
        assert_eq!(next(&q, &a).as_deref(), Some("x"));
        let mut q = queue();
        q.context_tracks[1].playable = false;
        assert_eq!(next(&q, &a), None, "c comes next, and nothing is known about that");
        q.blends.insert((a.uri.clone(), tracks[2].uri.clone()), blend(1500));
        assert_eq!(next(&q, &a).as_deref(), Some("c"));
    }

    #[test]
    fn the_queue_knows_what_comes_next() {
        for shuffle in [false, true] {
            for repeat in [RepeatMode::Off, RepeatMode::Context] {
                let mut q = QueueModel::new();
                q.repeat = repeat;
                q.set_shuffle(shuffle);
                let mut tracks: Vec<Track> = ["a", "b", "c", "d", "e", "f"].map(track).into();
                tracks[2].playable = false;
                tracks[4].artists = vec![catalog::ArtistRef { uri: "spotify:artist:x".into(), name: "X".into() }];
                q.set_blocked_artists(vec!["spotify:artist:x".into()]);
                q.set_context("Mix".into(), CONTEXT.into(), tracks.clone(), 1);
                q.add_to_queue(tracks[2].clone());
                q.add_to_queue(track("queued"));
                q.append_autoplay(vec![track("more"), tracks[4].clone(), track("and more")]);
                for _ in 0..12 {
                    let expected = q.peek_next().map(|t| t.title.clone());
                    let wraps = shuffle && repeat == RepeatMode::Context && expected.is_none();
                    let next = q.next_track(true).map(|t| t.title);
                    assert!(wraps || next == expected, "{next:?} instead of {expected:?}");
                }
            }
        }
    }

    #[test]
    fn the_queue_follows_a_song_that_already_plays() {
        let mut q = QueueModel::new();
        let tracks: Vec<Track> = ["a", "b", "c"].map(track).into();
        q.set_context("Mix".into(), CONTEXT.into(), tracks.clone(), 0);
        q.advance_to(&tracks[1].uri);
        assert_eq!(q.context_index, 1);
        // Queued while c was already mixed in.
        q.play_next(track("x"));
        q.advance_to(&tracks[2].uri);
        assert_eq!((q.context_index, q.peek_next().unwrap().title.as_str()), (2, "x"));
    }

    /// Four local songs of three seconds, and a player that is neither heard nor signed in.
    fn play(start: usize) -> (Player, Vec<Track>) {
        static SONGS: std::sync::LazyLock<Vec<Track>> = std::sync::LazyLock::new(|| {
            let dir = std::env::current_exe().unwrap().with_extension("songs");
            for name in ["HOME", "XDG_DATA_HOME", "LOCALAPPDATA", "SPOTIFY_DBRTS"] {
                std::env::set_var(name, &dir);
            }
            std::env::set_var("SPOTIFY_ACCESS_TOKEN", "none");
            std::env::set_var("RUSTIFY_FIXTURE", &dir);
            std::fs::create_dir_all(&dir).unwrap();
            let files: Vec<_> = ["a", "b", "c", "d"].map(|title| {
                let path = dir.join(format!("{title}.wav"));
                let mut wav = b"RIFF\xa4\xbb\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0".to_vec();
                wav.extend([8000u32, 16_000].map(u32::to_le_bytes).concat());
                wav.extend(b"\x02\0\x10\0data\x80\xbb\0\0");
                wav.extend((0..24_000).flat_map(|n| ((n % 80 - 40) as i16 * 200).to_le_bytes()));
                std::fs::write(&path, wav).unwrap();
                rustify_core::local_files::LocalFile {
                    uri: format!("spotify:local:x:x:{title}:3"), path, title: title.into(),
                    artist: String::new(), album: String::new(), duration_ms: 3000,
                }
            }).into();
            rustify_core::local_files::save_registry(&files).unwrap();
            files.iter().map(|f| f.as_track()).collect()
        });
        let tracks = SONGS.clone();
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let session = rt.block_on(AuthSession::from_default()).unwrap();
        let player = Player::spawn_with(session, AudioCache::new(std::env::current_exe().unwrap().with_extension("no-cache"), 0));
        player.play_context("Mix".into(), CONTEXT.into(), tracks.clone(), start);
        until(&player, "the start", |s| s.playing);
        assert_eq!(player.snapshot().audio_backend, "silent lab output");
        (player, tracks)
    }
    fn until(player: &Player, what: &str, done: impl Fn(&PlayerState) -> bool) -> Arc<PlayerState> {
        let start = Instant::now();
        loop {
            let state = player.snapshot();
            if done(&state) {
                return state;
            }
            assert!(state.error.is_none(), "{:?}", state.error);
            assert!(start.elapsed() < Duration::from_secs(10), "waited in vain: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    fn title(state: &PlayerState) -> &str {
        &state.now_playing.as_ref().unwrap().title
    }

    #[test]
    fn preview_does_not_replace_the_queue_or_resume_a_paused_song() {
        let (player, tracks) = play(0);
        player.set_repeat(RepeatMode::Track);
        player.set_shuffle(true);
        player.send(PlayerCommand::SetPaused(true));
        let before = until(&player, "paused", |s| s.paused && s.shuffle && s.repeat == RepeatMode::Track);
        let preview = || PlayerCommand::PreviewMix {
            songs: [1, 2].map(|i| (tracks[i].uri.clone(), tracks[i].duration_ms)),
            blend: blend(100),
        };
        player.send(preview());
        let during = until(&player, "overlap", |s| s.mix_preview.is_some_and(|p| p > 0.1));
        assert_eq!(title(&during), "a");
        assert_eq!(during.playback_generation, before.playback_generation);
        assert_eq!(during.finished_serial, before.finished_serial);
        assert!(during.paused && during.shuffle && during.repeat == RepeatMode::Track);
        player.send(PlayerCommand::StopMixPreview);
        let after = until(&player, "stop preview", |s| s.mix_preview.is_none());
        assert!(after.paused && !after.playing);
        assert_eq!(after.context_revision, before.context_revision);
        assert_eq!(after.upcoming.iter().map(|u| &u.track.uri).collect::<Vec<_>>(),
            before.upcoming.iter().map(|u| &u.track.uri).collect::<Vec<_>>());
        player.send(PlayerCommand::SetPaused(false));
        until(&player, "playing", |s| s.is_playing());
        player.send(preview());
        let overlap = until(&player, "another preview", |s| s.mix_preview.is_some_and(|p| p > 0.1));
        let done = until(&player, "automatic stop", |s| s.mix_preview.is_none() && s.position_ms > overlap.position_ms);
        assert_eq!(title(&done), "a");
        assert_eq!(done.playback_generation, before.playback_generation);
    }

    #[test]
    fn live_drafts_follow_the_audible_pair_after_the_bar_changes_song() {
        let (player, tracks) = play(0);
        player.send(mix(&tracks[..2]));
        let before = until(&player, "overlap", |s| s.mixing && s.position_ms >= 600);
        let edit = |blend, audition| PlayerCommand::EditMix {
            context_uri: CONTEXT.into(), songs: [0, 1].map(|i| (tracks[i].uri.clone(), tracks[i].duration_ms)),
            blend, audition,
        };
        // The UI can already have scheduled B -> C. A -> B is still editable.
        player.send(mix(&tracks[1..]));
        let changed = Blend { enter_ms: 900, loop_ms: 100, filter: FilterBlend::HighPass, ..blend(1500) };
        player.send(edit(Some(changed), true));
        let after = until(&player, "live timing", |s| {
            assert!(s.mix_preview.is_none());
            s.mixing_from.as_ref().is_some_and(|(a, b)| a == &tracks[0].uri && *b == changed) && s.position_ms >= 1000
        });
        assert_eq!(title(&after), "b");
        assert_eq!(before.playback_generation, after.playback_generation);
        assert_eq!(before.finished_serial, after.finished_serial);
        assert_eq!(after.duration_ms, 1500);
        player.send(edit(Some(blend(1500)), false));
        until(&player, "discard", |s| s.mixing_from.as_ref().is_some_and(|(_, b)| *b == blend(1500)));
        player.send(edit(None, true));
        let dry = until(&player, "no transition", |s| !s.mixing);
        assert!(dry.mixing_from.is_none() && dry.mix_preview.is_none() && dry.is_playing());
        assert_eq!(dry.playback_generation, before.playback_generation);
        player.send(edit(Some(blend(1500)), false));
        let restored = until(&player, "discard no transition", |s| s.mixing && s.position_ms > dry.position_ms);
        assert!(restored.mix_preview.is_none() && restored.is_playing());
        assert_eq!(restored.playback_generation, before.playback_generation);
    }

    #[test]
    fn editing_an_audition_keeps_its_clock_and_main_transport() {
        let (player, tracks) = play(0);
        let edit = |b| PlayerCommand::EditMix {
            context_uri: CONTEXT.into(), songs: [1, 2].map(|i| (tracks[i].uri.clone(), tracks[i].duration_ms)),
            blend: Some(b), audition: true,
        };
        let b = Blend { length_ms: 2000, ..blend(500) };
        player.send(edit(b));
        let started = until(&player, "audition", |s| s.mix_preview.is_some_and(|p| p > 0.15));
        let before = started.mix_preview.unwrap();
        for i in 1..=12 {
            player.send(edit(Blend { enter_ms: b.enter_ms + i * 10, loop_ms: 100, ..b }));
        }
        until(&player, "continued audition", |s| {
            assert!(s.mix_preview.is_some_and(|p| p + 0.001 >= before), "restarted: {:?}", s.mix_preview);
            assert_eq!(s.position_ms, started.position_ms);
            s.mix_preview.unwrap() > before + 0.1
        });
        player.send(PlayerCommand::StopMixPreview);
        let resumed = until(&player, "resume", |s| s.mix_preview.is_none() && s.position_ms > started.position_ms);
        assert!(resumed.is_playing());
        assert_eq!(resumed.playback_generation, started.playback_generation);
    }

    #[test]
    fn seeking_to_the_end_of_the_mix_scale_cues_the_next_song() {
        let (player, tracks) = play(0);
        player.send(mix(&tracks));
        let shortened = until(&player, "the shortened scale", |s| s.duration_ms == 1500);
        player.seek_ms(shortened.duration_ms);
        let next = until(&player, "the incoming song", |s| title(s) == "b" && s.playing && !s.audio_loading);
        assert_eq!(next.playback_generation, shortened.playback_generation + 1);
        assert!((500..800).contains(&next.position_ms), "{}", next.position_ms);
    }

    #[test]
    fn a_blend_cuts_the_outgoing_scale_and_hands_over_at_its_start() {
        let (player, tracks) = play(0);
        player.send(mix(&tracks[..2]));
        let before = until(&player, "the shortened first song", |s| {
            assert!(!s.audio_loading && title(s) == "a");
            s.duration_ms == 1500
        });
        assert!(before.position_ms < 1500, "{}", before.position_ms);
        let after = until(&player, "the blend", |s| {
            assert!(!s.audio_loading && s.playing);
            if title(s) != "b" {
                return false;
            }
            assert!(s.mixing, "handed over without a blend");
            true
        });
        assert!((500..1500).contains(&after.position_ms), "{}", after.position_ms);
        assert_eq!(after.playback_generation, before.playback_generation + 1);
        assert_eq!(after.finished_serial, before.finished_serial + 1);
        assert_eq!((after.context_index, after.upcoming.len(), after.duration_ms), (1, 2, 3000));
        assert_eq!(after.format_label, "Local file · 8.0 kHz");
        assert!(after.ab_repeat_available);
        until(&player, "the end of the blend", |s| {
            assert!(!s.audio_loading && title(s) == "b");
            !s.mixing
        });
        // Nothing is known about b and c.
        let end = until(&player, "the next song", |s| {
            assert!(!s.mixing);
            title(s) == "c" && s.playing
        });
        assert_eq!(end.playback_generation, after.playback_generation + 1);
        assert_eq!(end.finished_serial, after.finished_serial + 1);
    }

    #[test]
    fn a_seek_another_output_or_next_leaves_a_blend_cleanly() {
        let (player, tracks) = play(0);
        player.send(mix(&tracks));
        until(&player, "the blend", |s| s.mixing);
        player.seek_ms(200);
        let state = until(&player, "the seek", |s| !s.mixing);
        assert!(title(&state) == "b" && state.position_ms < 1500, "{} at {}", title(&state), state.position_ms);
        until(&player, "the blend again", |s| s.mixing);
        until(&player, "the handover", |s| title(s) == "c" && s.mixing);
        player.send(PlayerCommand::SetOutput(Some("Speakers".into())));
        let state = until(&player, "the other output", |s| !s.mixing && s.playing && !s.audio_loading);
        assert!(title(&state) == "c" && state.position_ms >= 500 && state.position_ms < 2500, "{} at {}", title(&state), state.position_ms);
        player.next();
        let state = until(&player, "next", |s| title(s) == "d" && s.playing);
        assert!(!state.mixing && state.position_ms < 1500);
    }

    #[test]
    fn a_blend_can_be_called_off_until_it_begins() {
        let (player, tracks) = play(0);
        // It is ready by then.
        let ready = |player: &Player| until(player, "a second", |s| s.position_ms > 1000);
        let no_blend = |player: &Player, next: &str| {
            let state = until(player, "the next song", |s| {
                assert!(!s.mixing);
                title(s) == next && s.playing
            });
            assert!(state.position_ms < 500, "from its start");
        };
        player.send(mix(&tracks));
        ready(&player);
        player.send(PlayerCommand::SetMix { context_uri: CONTEXT.into(), blends: HashMap::new() });
        no_blend(&player, "b");
        // A file that is not there.
        let mut gone = tracks[2].clone();
        gone.uri.push('x');
        player.play_next(gone.clone());
        player.send(mix(&[tracks[1].clone(), gone, tracks[3].clone()]));
        ready(&player);
        until(&player, "the end", |s| {
            assert!(!s.mixing);
            s.position_ms > 2500 && s.duration_ms == 3000
        });
        player.send(PlayerCommand::ClearQueue);
        no_blend(&player, "c");
        player.send(mix(&tracks));
        ready(&player);
        let generation = player.snapshot().playback_generation;
        player.send(PlayerCommand::SetAbRepeat { generation, action: AbRepeatAction::SetStart });
        no_blend(&player, "d");
    }

    fn engine() -> (Engine, Sender<PlayerCommand>) {
        let (tx, rx) = mpsc::channel();
        let dir = std::env::temp_dir().join(format!("rustify-engine-{}", std::process::id()));
        let cache = AudioCache::new(dir, 1 << 20);
        let loader = Loader::new(ApiClient::new("test"), cache.clone()).unwrap();
        let engine = Engine::new(Default::default(), rx, loader, cache, Arc::new(EqShared::new()));
        (engine, tx)
    }

    /// A track that is loading and will never arrive.
    fn loading() -> (Engine, Sender<PlayerCommand>, Arc<Load>) {
        let (mut engine, tx) = engine();
        let tracks = vec![track("a"), track("b")];
        engine.queue.set_context("list".into(), "spotify:album:x".into(), tracks, 0);
        engine.begin_track(track("a"));
        let load = engine.loader.stalled("spotify:track:a");
        engine.active = Some(load.clone());
        (engine, tx, load)
    }

    #[test]
    fn commands_work_while_a_download_hangs() {
        let (mut engine, tx, load) = loading();
        tx.send(PlayerCommand::Next).unwrap();
        let start = Instant::now();
        assert!(engine.wait_for_load(&load).is_none());
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(engine.pending.as_ref().unwrap().title, "b");

        let (mut engine, tx, load) = loading();
        tx.send(PlayerCommand::Stop).unwrap();
        assert!(engine.wait_for_load(&load).is_none());
        assert!(engine.stop_requested && engine.pending.is_none());
        engine.release_load(None);
        assert!(load.is_done());
    }

    #[test]
    fn pausing_a_loading_track_holds_it_and_pausing_again_continues() {
        let (mut engine, tx, load) = loading();
        engine.pending_seek = Some(5000);
        tx.send(PlayerCommand::TogglePause).unwrap();
        assert!(engine.wait_for_load(&load).is_none());
        assert!(engine.pending.is_none());
        assert!(engine.state.paused && !engine.state.audio_loading);
        assert_eq!(engine.state.position_ms, 5000);
        assert_eq!(engine.pending_seek, Some(5000));
        assert!(!load.is_done(), "the download goes on");

        // Next and pause in one go: the new track is the one that is held.
        let (mut engine, tx, load) = loading();
        tx.send(PlayerCommand::Next).unwrap();
        tx.send(PlayerCommand::TogglePause).unwrap();
        assert!(engine.wait_for_load(&load).is_none());
        assert!(engine.pending.is_none() && engine.state.paused);
        assert_eq!(engine.state.now_playing.as_ref().unwrap().title, "b");

        // Two quick presses cancel each other out.
        let (mut engine, tx, load) = loading();
        tx.send(PlayerCommand::TogglePause).unwrap();
        tx.send(PlayerCommand::TogglePause).unwrap();
        assert!(engine.wait_for_load(&load).is_none());
        assert_eq!(engine.pending.as_ref().unwrap().title, "a");
        assert!(!engine.state.paused);
    }

    #[test]
    fn switching_tracks_drops_only_the_old_download() {
        let (mut engine, _tx, load) = loading();
        engine.release_load(Some("spotify:track:a"));
        assert!(!load.is_done() && engine.active.is_some());
        engine.release_load(Some("spotify:track:b"));
        assert!(load.is_done() && engine.active.is_none());
    }

    #[test]
    fn a_broken_cache_entry_is_removed() {
        let (engine, _tx) = engine();
        engine.cache.put("spotify:track:broken", 2, &[9; 500]).unwrap();
        assert!(engine.open_cached("spotify:track:broken").is_none());
        assert!(engine.cache.open("spotify:track:broken").is_none());
        let _ = std::fs::remove_dir_all(engine.cache.dir());
    }

    #[test]
    fn a_broken_stream_releases_its_download() {
        let (mut engine, _tx) = engine();
        engine.queue.set_context(
            "list".into(),
            "spotify:album:x".into(),
            vec![track("a")],
            0,
        );
        let audio = rustify_audio::GrowingAudio::in_memory();
        audio
            .push(&vec![9; rustify_audio::growing::START_BYTES as usize])
            .unwrap();
        let load = engine.loader.stalled("spotify:track:a");
        load.ready(2, audio);
        engine.active = Some(load);
        engine.start_pending(track("a"));
        assert!(engine.active.is_none());
        assert!(engine
            .state
            .error
            .as_deref()
            .is_some_and(|e| e.contains("unrecognized cached audio")));
    }

    #[test]
    fn a_lost_output_resumes_at_the_same_place() {
        let (mut engine, _tx) = engine();
        engine.begin_track(track("a"));
        engine.state.playing = true;
        engine.reopen_output(42_000);
        assert_eq!(engine.pending.take().unwrap().title, "a");
        assert_eq!(engine.pending_seek, Some(42_000));
        for _ in 0..4 {
            engine.state.playing = true;
            engine.reopen_output(42_000);
        }
        assert!(engine.state.error.is_some() && !engine.state.playing);

        // A paused track stays paused.
        engine.device_losses.clear();
        engine.pending = None;
        engine.state.playing = false;
        engine.reopen_output(1_000);
        assert!(engine.pending.is_none());
    }

    #[test]
    fn only_automatic_tracks_are_skipped_when_broken() {
        let (mut engine, _tx) = engine();
        engine.queue.auto_advance = true;
        let tracks = vec![track("a"), track("b")];
        engine.queue.set_context("list".into(), "spotify:album:x".into(), tracks, 0);
        assert!(engine.skip_broken(false).is_none());
        assert_eq!(engine.skip_broken(true).unwrap().title, "b");
    }

    #[test]
    fn a_quality_reload_fetches_the_track_again_from_where_it_was() {
        let (mut engine, tx, load) = loading();
        engine.pending_seek = Some(1500);
        tx.send(PlayerCommand::ReloadAudio).unwrap();
        assert!(engine.drain_during_load());
        assert!(load.is_done(), "the old quality's download is dropped");
        assert_eq!(engine.pending.as_ref().unwrap().title, "a");
        assert_eq!(engine.pending_seek, Some(1500));
        assert!(!engine.pending_auto && !engine.pending_paused);
    }
}
