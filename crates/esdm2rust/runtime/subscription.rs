//! M8 `subscription`: the one runner of every projection, policy, process-manager feed and outbound handler. Events of
//! one key are handled in order, other keys side by side; the cursor moves over the gap-free prefix.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::cursor::{self, Last};
use crate::failure::{self, Failure, Passed, Tried, delay, pause};
use crate::registry::{Ended, Registry, Slot, durably, now};

/// Keys a subscription has in work at once; one key's events go one after another.
pub const IN_FLIGHT: usize = 16;
/// Events taken in behind the oldest open one: the handled ones wait for the cursor behind it.
pub const WINDOW: usize = 1024;
/// And the payloads of all of them together, as text.
pub const WINDOW_BYTES: usize = 67_108_864;
/// A cursor is saved at most this often, over the events handled without a gap.
pub const SAVE_EVERY: Duration = Duration::from_millis(100);
/// An event without an answer for this long shows as retrying, so a feed that stands still is seen.
pub const STANDSTILL: Duration = Duration::from_secs(30);
/// How often a halted subscription looks whether the repair CLI released it.
pub const RELEASE_POLL: Duration = Duration::from_secs(1);
/// Events and requests in work may finish for this long when the process stops.
pub const STOP_DEADLINE: Duration = Duration::from_secs(8);

/// One event subscription: the feed it reads, and how one event is handled.
pub trait Subscription: Send + Sync + 'static {
    type Event: Send + Sync + 'static;

    /// The event's position in the log, and what a failure names.
    fn place(event: &Self::Event) -> (i64, Slot);
    /// The hash the store gave the event, and the bytes of its payload as text.
    fn mark(_: &Self::Event) -> (Option<String>, usize) {
        (None, 0)
    }
    /// Fails when the event store is not the one the cursor comes from.
    fn same_store(&self, _after: Option<i64>, _last: Option<&Last>) -> impl Future<Output = Result<(), Failure>> + Send {
        std::future::ready(Ok(()))
    }
    /// How long an open feed has to stay open before it counts as one that works.
    fn settles(&self) -> Duration {
        crate::store::SETTLES
    }
    fn feed(&self, after: Option<i64>) -> impl Future<Output = Result<BoxStream<'static, Result<Self::Event, Failure>>, Failure>> + Send;
    /// The lane (row, instance, target) of an event; `None` passes over a type no handler of this subscription takes.
    fn key(&self, event: &Self::Event) -> Result<Option<String>, Failure>;
    fn handle(&self, event: &Self::Event) -> impl Future<Output = Result<(), Failure>> + Send;
}

/// What one read of the feed gave.
enum Next<E> {
    /// The feed works; a quiet one shows as running from here on.
    Connected,
    Event { event: E, position: i64, slot: Slot, keyed: Tried<Option<String>> },
    /// The read itself ended the feed; true when it lost its document.
    Ended(bool),
}

type Feed<E> = tokio::sync::Mutex<Option<BoxStream<'static, Result<E, Failure>>>>;
/// A save of the cursor: its position, the skipped events it passes and whether the store took it.
type Save = BoxFuture<'static, (i64, Vec<String>, Result<(), mongodb::error::Error>)>;

/// How a feed came to its end.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// It halted, or the worker stops.
    Whole,
    /// Its document is gone, so nothing could hold its halt.
    Lost,
}

/// M8 `run`: runs one subscription until the worker stops: it follows its feed, and while halted it waits for the
/// repair CLI. It returns before a stop only when its document is gone, which ends the worker.
pub async fn run<S: Subscription>(registry: Registry, id: String, lanes: Arc<Lanes>, subscription: Arc<S>) {
    let stopping = registry.stopping().clone();
    for attempt in 1.. {
        registry.register(&id).await;
        if !registry.is_halted(&id).await {
            match AssertUnwindSafe(follow(&registry, &id, &lanes, &subscription)).catch_unwind().await {
                Ok(End::Lost) => return,
                Ok(End::Whole) => {}
                Err(panic) => {
                    // A panic of the runner itself is no event's failure: it is told, and the feed starts over at the cursor.
                    tracing::error!(critical = true, subscription = id, error = %Failure::panicked(panic).message, "the runner panicked");
                    pause(delay(attempt)).await;
                }
            }
        }
        while !stopping.is_ended() && registry.is_halted(&id).await {
            tokio::select! {
                () = tokio::time::sleep(RELEASE_POLL) => {}
                () = stopping.ended() => {}
            }
        }
        if stopping.is_ended() {
            return;
        }
        tracing::info!(subscription = id, "the subscription goes on");
    }
}

/// The next item of the feed, opening it first; after a failure the next call opens it again at `after`. Nothing: the
/// feed is open and works.
async fn read<S: Subscription>(subscription: &S, feed: &Feed<S::Event>, after: Option<i64>, last: Option<&Last>) -> Result<Option<S::Event>, Failure> {
    let mut open = feed.lock().await;
    let mut settles = None;
    if open.is_none() {
        subscription.same_store(after, last).await?;
        *open = Some(subscription.feed(after).await?);
        settles = Some(subscription.settles());
    }
    let stream = open.as_mut().expect("opened above");
    let next = AssertUnwindSafe(stream.next()).catch_unwind();
    let item = match settles {
        Some(Duration::ZERO) => return Ok(None),
        // A stream that opens and breaks off each time is still the same failure.
        Some(time) => match tokio::time::timeout(time, next).await {
            Ok(item) => item,
            Err(_) => return Ok(None),
        },
        None => next.await,
    };
    let item = match item {
        Ok(Some(item)) => item,
        Ok(None) => Err(Failure::transient("the feed ended")),
        Err(panic) => Err(Failure::panicked(panic)),
    };
    if item.is_err() {
        *open = None;
    }
    item.map(Some)
}

/// What every read of one feed needs.
struct Reader<S: Subscription> {
    registry: Registry,
    id: String,
    subscription: Arc<S>,
    feed: Feed<S::Event>,
    ended: Ended,
    skipped: HashSet<String>,
}

/// One event of the feed with its lane, both under the failure rule.
async fn next<S: Subscription>(reader: Arc<Reader<S>>, after: Option<i64>, last: Option<Last>) -> Next<S::Event> {
    let Reader { registry, id, subscription, feed, ended, skipped } = &*reader;
    let got = failure::read_or_halt(registry, id, after, ended, || read(&**subscription, feed, after, last.as_ref())).await;
    let Tried::Passed(Passed { value, .. }) = got else { return Next::Ended(matches!(got, Tried::Lost)) };
    registry.connected(id).await;
    let Some(event) = value else { return Next::Connected };
    let (position, slot) = S::place(&event);
    if skipped.contains(&slot.id) {
        return Next::Event { event, position, slot, keyed: Tried::Past };
    }
    let keyed = failure::value_or_halt(registry, id, &slot, ended, false, false, || std::future::ready(()).map(|()| subscription.key(&event))).await;
    if let Tried::Passed(Passed { value: None, troubled }) = &keyed {
        tracing::debug!(subscription = id, event = %slot.id, r#type = %slot.ty, "no handler takes this event");
        if *troubled {
            registry.passed(id, &slot).await;
        }
    }
    Next::Event { event, position, slot, keyed }
}

/// The events being handled now, with the time their step began.
type Started = Arc<Mutex<BTreeMap<i64, (Slot, Instant, String)>>>;

/// Takes the event out of `Started` however its step ends.
struct Running(Started, i64);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).remove(&self.1);
    }
}

/// Shows every event that has no answer since `STANDSTILL`, on a clock of its own: a save that hangs holds up nothing here.
async fn watch(registry: Registry, id: String, started: Started) {
    loop {
        tokio::time::sleep(SAVE_EVERY).await;
        let still: Vec<(Slot, String)> = {
            let started = started.lock().unwrap_or_else(|e| e.into_inner());
            started.values().filter(|(_, at, _)| at.elapsed() >= STANDSTILL).map(|(slot, _, since)| (slot.clone(), since.clone())).collect()
        };
        for (slot, since) in still {
            registry.standstill(&id, &slot, &format!("no progress for {} s", STANDSTILL.as_secs()), since).await;
        }
    }
}

/// An event that does not pass, by a panic of the failure rule too, ends the feed before the next event of its key starts.
struct Open(Ended);

impl Drop for Open {
    fn drop(&mut self) {
        self.0.end();
    }
}

struct Watched(tokio::task::JoinHandle<()>);

impl Drop for Watched {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Follows the feed from the cursor until an event or a read halts the subscription, or the worker stops.
async fn follow<S: Subscription>(registry: &Registry, id: &str, lanes: &Arc<Lanes>, subscription: &Arc<S>) -> End {
    let start = durably(id, "the cursor", || cursor::resume(registry.db(), id)).await;
    let mut skipped = start.skipped.clone();
    let mut window = Window::new(start.position, start.last);
    registry.set_reached(id, start.position);
    let (mut saved, mut after) = (start.position, start.position);
    // Ended by a halt or a stop: no event starts, no failed one is tried again, what runs may finish.
    let ended = Ended::default();
    let stopping = registry.stopping();
    let passes_over = start.skipped.into_iter().collect();
    let reader = Arc::new(Reader { registry: registry.clone(), id: id.to_owned(), subscription: subscription.clone(), feed: Feed::default(), ended: ended.clone(), skipped: passes_over });
    let reading = |after, last| next(reader.clone(), after, last).boxed();
    let mut reads: BoxFuture<'static, Next<S::Event>> = reading(after, window.last().cloned());
    let mut running = FuturesUnordered::new();
    let mut lanes_in_work = HashMap::<String, usize>::new();
    let mut saving: Option<Save> = None;
    let mut end = End::Whole;
    let mut deadline: Option<Instant> = None;
    let started = Started::default();
    let _watched = Watched(tokio::spawn(watch(registry.clone(), id.to_owned(), started.clone())));
    let mut tick = tokio::time::interval(SAVE_EVERY);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    while !(ended.is_ended() && running.is_empty()) {
        let room = !ended.is_ended() && lanes_in_work.len() < IN_FLIGHT && !window.is_full();
        tokio::select! {
            biased;
            () = stopping.ended(), if deadline.is_none() => {
                deadline = Some(Instant::now() + STOP_DEADLINE);
                ended.end();
            }
            () = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => break,
            Some((position, slot, key, joined)) = running.next(), if !running.is_empty() => {
                let (position, slot, key, joined): (i64, Slot, String, Result<Tried<()>, tokio::task::JoinError>) = (position, slot, key, joined);
                if let Some(left) = lanes_in_work.get_mut(&key) {
                    *left -= 1;
                    if *left == 0 {
                        lanes_in_work.remove(&key);
                    }
                }
                match joined {
                    Ok(Tried::Passed(_) | Tried::Past) => window.done(position),
                    Ok(Tried::Open) => {}
                    Ok(Tried::Lost) => end = End::Lost,
                    // The failure rule itself failed: the event is closed as halted, so the runner never waits for it.
                    Err(error) => {
                        ended.end();
                        registry.halt(id, &slot, &Failure::from(error).message, failure::DETERMINISTIC_ATTEMPTS).await;
                    }
                }
                registry.set_reached(id, window.savable());
            }
            (position, passed, stored) = async { saving.as_mut().expect("a save").await }, if saving.is_some() => {
                saving = None;
                match stored {
                    Ok(()) => {
                        saved = Some(position);
                        skipped.retain(|event| !passed.contains(event));
                    }
                    Err(error) => tracing::debug!(subscription = id, %error, "cursor not saved yet"),
                }
            }
            item = &mut reads, if room => {
                match item {
                    Next::Ended(lost) => {
                        ended.end();
                        if lost {
                            end = End::Lost;
                        }
                    }
                    Next::Connected => {}
                    Next::Event { event, position, slot, keyed } => {
                        after = Some(position);
                        let (hash, bytes) = S::mark(&event);
                        let handled = matches!(keyed, Tried::Passed(Passed { value: Some(_), .. }));
                        window.admit(position, hash, if handled { bytes } else { 0 });
                        match keyed {
                            Tried::Open => ended.end(),
                            Tried::Lost => {
                                ended.end();
                                end = End::Lost;
                            }
                            Tried::Past | Tried::Passed(Passed { value: None, .. }) => {
                                window.done(position);
                                registry.set_reached(id, window.savable());
                            }
                            Tried::Passed(Passed { value: Some(key), troubled }) => {
                                *lanes_in_work.entry(key.clone()).or_default() += 1;
                                let (registry, id, subscription, ended, started, shown) =
                                    (registry.clone(), id.to_owned(), subscription.clone(), ended.clone(), started.clone(), slot.clone());
                                let step = lanes.queue(&key, async move {
                                    // Behind a halt or a stop nothing starts: those events stay after the cursor.
                                    if ended.is_ended() {
                                        return Tried::Open;
                                    }
                                    let open = Open(ended.clone());
                                    let handled = failure::handle_or_halt(&registry, &id, &slot, &ended, troubled, || async {
                                        started.lock().unwrap_or_else(|e| e.into_inner()).insert(position, (slot.clone(), Instant::now(), now()));
                                        let _running = Running(started.clone(), position);
                                        subscription.handle(&event).await
                                    });
                                    let tried = handled.await;
                                    if matches!(tried, Tried::Passed(_) | Tried::Past) {
                                        std::mem::forget(open);
                                    }
                                    tried
                                });
                                running.push(tokio::spawn(step).map(move |joined| (position, shown, key, joined)));
                            }
                        }
                    }
                }
                reads = reading(after, window.last().cloned());
            }
            _ = tick.tick() => {
                if let Some(position) = window.savable().filter(|p| saving.is_none() && saved != Some(*p)) {
                    let (db, id, last, passed) = (registry.db().clone(), id.to_owned(), window.last().cloned(), passed(&skipped, position));
                    saving = Some(async move { let stored = cursor::save(&db, &id, position, last.as_ref(), &passed).await; (position, passed, stored) }.boxed());
                }
            }
        }
    }
    drop(reads);
    drop(saving);
    if let Some(position) = window.savable().filter(|p| saved != Some(*p)) {
        let passed = passed(&skipped, position);
        durably(id, "the cursor", || cursor::save(registry.db(), id, position, window.last(), &passed)).await;
    }
    end
}

/// The skipped events a cursor at `position` has passed.
fn passed(skipped: &[String], position: i64) -> Vec<String> {
    skipped.iter().filter(|event| event.parse().is_ok_and(|at: i64| at <= position)).cloned().collect()
}

/// One step at a time per key, in the order the steps were queued; other keys go on beside it,
/// so a slow or failing key never holds up another one.
#[derive(Default)]
pub struct Lanes {
    tails: Mutex<HashMap<String, (u64, oneshot::Receiver<()>)>>,
    tickets: AtomicU64,
}

impl Lanes {
    /// M8 `lanes.queue`: the place in line is taken by this call, not when the returned future first runs.
    pub fn queue<F>(self: &Arc<Self>, key: &str, task: F) -> impl Future<Output = F::Output> + Send + 'static
    where
        F: Future + Send + 'static,
        F::Output: Send,
    {
        let (done, tail) = oneshot::channel::<()>();
        let ticket = self.tickets.fetch_add(1, Ordering::Relaxed);
        let before = self.tails.lock().unwrap_or_else(|e| e.into_inner()).insert(key.to_owned(), (ticket, tail));
        let (lanes, key) = (self.clone(), key.to_owned());
        async move {
            // A dropped sender wakes the next step too, so a cancelled step never blocks its lane.
            let _done = done;
            if let Some((_, before)) = before {
                let _ = before.await;
            }
            let out = task.await;
            let mut tails = lanes.tails.lock().unwrap_or_else(|e| e.into_inner());
            if tails.get(&key).is_some_and(|(last, _)| *last == ticket) {
                tails.remove(&key);
            }
            out
        }
    }
}

/// The admitted positions in feed order; the savable cursor is the last one of the done prefix.
pub struct Window {
    open: VecDeque<Admitted>,
    reached: Option<i64>,
    last: Option<Last>,
    bytes: usize,
}

struct Admitted {
    position: i64,
    hash: Option<String>,
    bytes: usize,
    done: bool,
}

impl Window {
    pub fn new(start: Option<i64>, last: Option<Last>) -> Self {
        Self { open: VecDeque::new(), reached: start, last, bytes: 0 }
    }

    /// Whether the next event has to wait for the oldest open one.
    pub fn is_full(&self) -> bool {
        self.open.len() > WINDOW || self.bytes >= WINDOW_BYTES
    }

    /// M8 `window.admit`: takes the next event of the feed in line.
    pub fn admit(&mut self, position: i64, hash: Option<String>, bytes: usize) {
        self.bytes += bytes;
        self.open.push_back(Admitted { position, hash, bytes, done: false });
    }

    /// M8 `window.done`: an event is handled; the gap-free prefix moves on.
    pub fn done(&mut self, position: i64) {
        if let Ok(index) = self.open.binary_search_by_key(&position, |event| event.position) {
            self.open[index].done = true;
        }
        while let Some(event) = self.open.pop_front_if(|event| event.done) {
            self.bytes -= event.bytes;
            self.reached = Some(event.position);
            if let Some(hash) = event.hash {
                self.last = Some(Last { id: event.position.to_string(), hash });
            }
        }
    }

    pub fn savable(&self) -> Option<i64> {
        self.reached
    }

    /// The newest event of the done prefix whose hash is known.
    pub fn last(&self) -> Option<&Last> {
        self.last.as_ref()
    }
}
