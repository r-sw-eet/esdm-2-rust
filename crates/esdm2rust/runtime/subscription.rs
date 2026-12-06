//! M8 `subscription`: one loop for every subscription on both stores (projections, policies,
//! process-manager feeds, outbound handlers). It never ends on its own: a lost feed reconnects,
//! a halt waits for the repair CLI and resumes at the cursor (1002, D3, D5).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use tokio::sync::oneshot;

use crate::failure::{self, Failure, Pace};
use crate::registry::{Registry, Slot};

/// Events a subscription handles at once; one key's events still go one after another.
pub const IN_FLIGHT: usize = 16;
/// Events admitted while an older one is still open: the handled ones wait for the cursor behind it.
pub const WINDOW: usize = 1024;
/// A cursor is saved at most this often, over the events handled without a gap.
const SAVE_EVERY: Duration = Duration::from_millis(100);
/// No event halted the subscription yet.
const NONE: u64 = u64::MAX;
/// How often a halted subscription looks whether the repair CLI lifted its halt.
const LIFT_POLL: Duration = Duration::from_secs(1);

/// One event subscription: where it stands, the feed after that, and how one event is handled.
pub trait Subscription: Send + Sync + 'static {
    type Event: Send + Sync + 'static;

    /// The event's id and type.
    fn position(event: &Self::Event) -> (String, String);
    /// The id of the last event done with, kept durably (M7).
    fn cursor(&self) -> impl Future<Output = Result<Option<String>, Failure>> + Send;
    fn feed(&self, after: Option<String>) -> impl Future<Output = Result<BoxStream<'static, Result<Self::Event, Failure>>, Failure>> + Send;
    /// The lane (row, instance, target) an event belongs to; `None` passes over an event of a type
    /// no handler of this subscription takes (D7).
    fn key(&self, event: &Self::Event) -> Option<String>;
    fn handle(&self, event: &Self::Event) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Moves the durable cursor to `position`.
    fn save(&self, position: &str) -> impl Future<Output = Result<(), Failure>> + Send;
}

/// Why `follow` stopped: the feed was lost, or the subscription halted.
enum Stop {
    Lost(Failure),
    Halted,
}

/// The reads of the feed since an event last arrived: they pace the reconnect, and the ones that
/// were no outage count at the cursor towards the halt, durably, until an event arrives (D3).
#[derive(Default)]
struct Reads {
    tries: usize,
    after: Option<String>,
    failed: Option<Slot>,
    counted: bool,
}

impl Reads {
    async fn lost(&mut self, registry: &Registry, id: &str, pace: Pace, failure: Failure) {
        self.tries += 1;
        let slot = Slot::read(self.after.as_deref());
        if self.failed.as_ref().is_some_and(|s| *s != slot) {
            self.arrived(registry, id).await;
            self.tries = 1;
        }
        self.failed = Some(slot.clone());
        self.counted |= !failure.transient;
        failure::read_or_halt(registry, id, pace, &slot, &failure, self.tries).await;
    }

    /// The store answered a read at the cursor again. After an outage alone the feed runs, quiet
    /// or not; a counted failure stays on record until an event gets through.
    async fn opened(&mut self, registry: &Registry, id: &str) {
        if self.counted {
            return;
        }
        if let Some(slot) = self.failed.take() {
            registry.reconnected(id, &slot).await;
        }
        self.tries = 0;
    }

    async fn arrived(&mut self, registry: &Registry, id: &str) {
        if let Some(slot) = self.failed.take() {
            registry.passed(id, &slot).await;
        }
        self.tries = 0;
        self.counted = false;
    }
}

/// M8 `run`: follows a subscription for as long as the app runs, up to `IN_FLIGHT` events at once and
/// `WINDOW` behind the oldest open one, one key's events in log order; the cursor moves over the
/// prefix handled without a gap.
pub async fn run<S: Subscription>(registry: Registry, id: String, pace: Pace, lanes: Arc<Lanes>, subscription: Arc<S>) {
    registry.register(&id).await;
    let mut reads = Reads::default();
    loop {
        if registry.is_halted(&id) {
            registry.until_lifted(&id, LIFT_POLL).await;
            reads = Reads::default();
        }
        let skips = registry.skips(&id).await;
        // A panic of the loop itself must not end the task unseen: it is a failure of the read that is no outage.
        let stop = AssertUnwindSafe(follow(&registry, &id, pace, &lanes, &subscription, &skips, &mut reads)).catch_unwind().await;
        match stop.unwrap_or_else(|panic| Stop::Lost(Failure::panicked(panic))) {
            Stop::Lost(failure) => reads.lost(&registry, &id, pace, failure).await,
            Stop::Halted => {}
        }
    }
}

async fn follow<S: Subscription>(registry: &Registry, id: &str, pace: Pace, lanes: &Arc<Lanes>, subscription: &Arc<S>, skips: &[String], reads: &mut Reads) -> Stop {
    let cursor = match subscription.cursor().await {
        Ok(cursor) => cursor,
        Err(failure) => return Stop::Lost(failure),
    };
    reads.after = cursor.clone();
    let mut feed = match subscription.feed(cursor.clone()).await {
        Ok(feed) => feed,
        Err(failure) => return Stop::Lost(failure),
    };
    reads.opened(registry, id).await;
    let mut window = Window { base: 0, pending: VecDeque::new(), reached: cursor.clone(), saved: cursor };
    let mut running = FuturesUnordered::new();
    // The feed order of the oldest event the subscription halted on; `NONE` while none did.
    let halted = Arc::new(AtomicU64::new(NONE));
    let mut ended: Option<Failure> = None;
    let mut flush = tokio::time::interval(SAVE_EVERY);
    flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let open = ended.is_none() && halted.load(Ordering::SeqCst) == NONE && running.len() < IN_FLIGHT && window.pending.len() < WINDOW;
        tokio::select! {
            biased;
            Some((seq, position, joined)) = running.next(), if !running.is_empty() => match joined {
                Ok(true) => window.done(seq),
                Ok(false) => {}
                // The step died outside the failure rule (R6-4): a panic counts as an attempt, a stray cancel
                // retries, and the feed reopens at the cursor so the event runs again, until the third halts.
                Err(error) => {
                    let ((event_id, ty), error): ((String, String), tokio::task::JoinError) = (position, error);
                    let failure = if error.is_panic() { Failure::panicked(error.into_panic()) } else { Failure::transient(format!("the step did not finish: {error}")) };
                    // Newer steps of the window stop as on a halt, so the lane's order holds when the event runs again.
                    halted.fetch_min(seq, Ordering::SeqCst);
                    if registry.failed(id, &Slot::event(&event_id, &ty), &failure).await {
                        // Transient: the attempt is counted on the event, not again on the read.
                        ended.get_or_insert_with(|| Failure::transient("a step did not finish, the feed reopens at the cursor"));
                    }
                }
            },
            // A read that panics ends the feed like a failed one: the steps in flight finish and the cursor is saved first.
            next = AssertUnwindSafe(feed.next()).catch_unwind(), if open => match next {
                Err(panic) => ended = Some(Failure::panicked(panic)),
                Ok(None) => ended = Some(Failure::transient("the feed ended")),
                Ok(Some(Err(failure))) => ended = Some(failure),
                Ok(Some(Ok(event))) => {
                    reads.arrived(registry, id).await;
                    let position = S::position(&event);
                    let seq = window.admit(position.0.clone());
                    let slot = Slot::event(&position.0, &position.1);
                    if skips.contains(&position.0) {
                        tracing::warn!(subscription = id, event = %position.0, "passed over by `ops skip`");
                        window.done(seq);
                        continue;
                    }
                    // The lane key is worked out under the failure rule as well: without it the event has no lane.
                    let key = failure::value_or_halt(registry, id, pace, &slot, false, false, || {
                        let key = subscription.key(&event);
                        async move { Ok(key) }
                    });
                    match key.await {
                        None => {
                            halted.fetch_min(seq, Ordering::SeqCst);
                        }
                        Some(failure::Passed { value: None, troubled }) => {
                            if troubled {
                                registry.passed(id, &slot).await;
                            }
                            tracing::debug!(subscription = id, event = %position.0, r#type = %position.1, "no handler takes this type");
                            window.done(seq);
                        }
                        Some(failure::Passed { value: Some(key), troubled }) => {
                            let (registry, id, subscription, halted) = (registry.clone(), id.to_owned(), subscription.clone(), halted.clone());
                            let step = lanes.queue(&key, async move {
                                // A step after the oldest halted event never runs; an older one of another lane still does.
                                if seq > halted.load(Ordering::SeqCst) {
                                    return false;
                                }
                                let run = AssertUnwindSafe(failure::handle_or_halt(&registry, &id, pace, &slot, troubled, || subscription.handle(&event)));
                                let ok = match run.catch_unwind().await {
                                    Ok(ok) => ok,
                                    // A panic that got past the rule's own guard is an attempt too; the lane holds until it is
                                    // counted, and the feed reads the event again from the cursor (R6-4).
                                    Err(panic) => {
                                        registry.failed(&id, &slot, &Failure::panicked(panic)).await;
                                        false
                                    }
                                };
                                if !ok {
                                    halted.fetch_min(seq, Ordering::SeqCst);
                                }
                                ok
                            });
                            running.push(tokio::spawn(step).map(move |joined| (seq, position, joined)));
                        }
                    }
                }
            },
            _ = flush.tick() => {
                window.save(id, &**subscription).await;
                reads.after.clone_from(&window.saved);
            }
        }
        let stopped = halted.load(Ordering::SeqCst) != NONE;
        if (stopped || ended.is_some()) && running.is_empty() {
            window.save(id, &**subscription).await;
            reads.after.clone_from(&window.saved);
            return match ended {
                Some(failure) if !stopped || !registry.is_halted(id) => Stop::Lost(failure),
                _ => Stop::Halted,
            };
        }
    }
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

/// The feed's events in log order; the cursor moves only over the prefix handled without a gap.
struct Window {
    base: u64,
    pending: VecDeque<(String, bool)>,
    reached: Option<String>,
    saved: Option<String>,
}

impl Window {
    /// M8 `window.admit`: takes the next event of the feed in line.
    fn admit(&mut self, id: String) -> u64 {
        self.pending.push_back((id, false));
        self.base + self.pending.len() as u64 - 1
    }

    /// M8 `window.done`: an event is handled; the gap-free prefix moves on.
    fn done(&mut self, seq: u64) {
        if let Some(entry) = self.pending.get_mut((seq - self.base) as usize) {
            entry.1 = true;
        }
        while self.pending.front().is_some_and(|(_, done)| *done) {
            self.reached = self.pending.pop_front().map(|(id, _)| id);
            self.base += 1;
        }
    }

    async fn save<S: Subscription>(&mut self, id: &str, subscription: &S) {
        if self.reached == self.saved {
            return;
        }
        let Some(reached) = self.reached.clone() else { return };
        match subscription.save(&reached).await {
            Ok(()) => self.saved = Some(reached),
            Err(failure) => tracing::warn!(subscription = id, error = %failure.message, "cursor not saved, the next save moves it"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use serde_json::{Value, json};

    use super::*;
    use crate::failure::DETERMINISTIC_ATTEMPTS as ATTEMPTS;
    use crate::registry::READ_AFTER;

    const FAST: Pace = Pace { first: Duration::from_millis(1), max: Duration::from_millis(4) };

    async fn until(limit: Duration, done: impl Fn() -> bool) -> bool {
        let start = std::time::Instant::now();
        while start.elapsed() < limit {
            if done() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        done()
    }

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    async fn state(registry: &Registry, id: &str) -> String {
        let all = registry.statuses().await.unwrap();
        all.iter().find(|s| s["id"] == id).map_or_else(String::new, |s| s["state"].as_str().unwrap().to_owned())
    }

    async fn halts(registry: &Registry, id: &str) {
        assert!(until(Duration::from_secs(3), || registry.is_halted(id)).await, "{id} did not halt");
        settle().await;
    }

    fn start<S: Subscription>(registry: &Registry, id: &str, subscription: S) -> Arc<S> {
        let subscription = Arc::new(subscription);
        tokio::spawn(run(registry.clone(), id.to_owned(), FAST, Arc::default(), subscription.clone()));
        subscription
    }

    /// A feed of events `1..=len` on one lane, a durable cursor, and a handler that fails as `fail` says.
    struct Fake {
        events: Vec<String>,
        cursor: Arc<Mutex<Option<String>>>,
        handled: Arc<Mutex<Vec<String>>>,
        fail: fn(&str, usize) -> Option<Failure>,
        calls: Arc<AtomicUsize>,
    }

    impl Fake {
        fn new(len: usize, fail: fn(&str, usize) -> Option<Failure>) -> Self {
            Self { events: (1..=len).map(|i| i.to_string()).collect(), cursor: Arc::default(), handled: Arc::default(), fail, calls: Arc::default() }
        }
    }

    impl Subscription for Fake {
        type Event = String;

        fn position(event: &String) -> (String, String) {
            (event.clone(), "io.esdm.test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(self.cursor.lock().unwrap().clone())
        }
        async fn feed(&self, after: Option<String>) -> Result<BoxStream<'static, Result<String, Failure>>, Failure> {
            let start = after.and_then(|a| self.events.iter().position(|e| *e == a)).map_or(0, |i| i + 1);
            let rest: Vec<Result<String, Failure>> = self.events[start..].iter().cloned().map(Ok).collect();
            // A live feed never ends; pending keeps `run` from reconnecting in a loop.
            Ok(futures::stream::iter(rest).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, _: &String) -> Option<String> {
            Some("one".to_owned())
        }
        async fn handle(&self, event: &String) -> Result<(), Failure> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(failure) = (self.fail)(event, call) {
                return Err(failure);
            }
            self.handled.lock().unwrap().push(event.clone());
            Ok(())
        }
        async fn save(&self, position: &str) -> Result<(), Failure> {
            *self.cursor.lock().unwrap() = Some(position.to_owned());
            Ok(())
        }
    }

    /// Events 1 and 2 on lane `a` (1 waits for `gate`), event 3 on lane `b` fails for good.
    struct Older {
        gate: Arc<tokio::sync::Notify>,
        handled: Arc<Mutex<Vec<String>>>,
        cursor: Arc<Mutex<Option<String>>>,
    }

    impl Subscription for Older {
        type Event = String;

        fn position(event: &String) -> (String, String) {
            (event.clone(), "io.esdm.test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(self.cursor.lock().unwrap().clone())
        }
        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<String, Failure>>, Failure> {
            Ok(futures::stream::iter(["1", "2", "3"].map(|e| Ok(e.to_owned()))).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, event: &String) -> Option<String> {
            Some(if event == "3" { "b" } else { "a" }.to_owned())
        }
        async fn handle(&self, event: &String) -> Result<(), Failure> {
            match event.as_str() {
                "1" => self.gate.notified().await,
                "3" => return Err(Failure::fatal("boom")),
                _ => {}
            }
            self.handled.lock().unwrap().push(event.clone());
            Ok(())
        }
        async fn save(&self, position: &str) -> Result<(), Failure> {
            *self.cursor.lock().unwrap() = Some(position.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_halt_in_one_lane_still_lets_older_events_of_other_lanes_run() {
        let registry = Registry::memory();
        let older = Older { gate: Arc::new(tokio::sync::Notify::new()), handled: Arc::default(), cursor: Arc::default() };
        let (gate, handled, cursor) = (older.gate.clone(), older.handled.clone(), older.cursor.clone());
        start(&registry, "older", older);
        halts(&registry, "older").await;
        gate.notify_one();
        // Event 2 is older than the halt on 3, so it runs and the cursor stops just before the halt.
        assert!(until(Duration::from_secs(3), || cursor.lock().unwrap().as_deref() == Some("2")).await, "cursor {:?}", cursor.lock().unwrap());
        assert_eq!(*handled.lock().unwrap(), ["1", "2"]);
    }

    #[tokio::test]
    async fn a_transient_failure_is_retried_past_three_attempts_and_never_halts() {
        // A rule that counted lost races against the three tries would halt here on try 3.
        let registry = Registry::memory();
        let fake = start(&registry, "t", Fake::new(2, |e, call| (e == "1" && call < 6).then(|| Failure::transient("lost race"))));
        settle().await;
        assert_eq!(*fake.handled.lock().unwrap(), ["1", "2"]);
        assert_eq!(state(&registry, "t").await, "running");
    }

    #[tokio::test]
    async fn a_failing_event_halts_its_subscription_after_three_tries_and_nothing_after_it_is_handled() {
        let registry = Registry::memory();
        let fake = start(&registry, "halts", Fake::new(4, |e, _| (e == "2").then(|| Failure::fatal("boom"))));
        halts(&registry, "halts").await;
        assert_eq!(*fake.handled.lock().unwrap(), ["1"], "events after the failing one must not be handled");
        assert_eq!(fake.cursor.lock().unwrap().as_deref(), Some("1"), "the cursor stays before the event");
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1 + ATTEMPTS);
        let halted = registry.halted().await.unwrap();
        assert_eq!((halted.len(), &halted[0]["id"]), (1, &json!("halts")));
        assert_eq!(halted[0]["event"], json!({ "id": "2", "type": "io.esdm.test.ticked" }));
        assert!(halted[0]["error"].as_str().unwrap().contains("boom"));
        let keys: Vec<&str> = halted[0].as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["id", "state", "event", "error", "attempts", "since"]);
    }

    #[tokio::test]
    async fn the_stored_cursor_moves_while_the_subscription_runs_not_only_when_it_stops() {
        let registry = Registry::memory();
        let fake = start(&registry, "moves", Fake::new(3, |_, _| None));
        // The feed stays open after event 3: only the periodic save can store the cursor.
        assert!(until(Duration::from_secs(2), || fake.cursor.lock().unwrap().as_deref() == Some("3")).await, "the cursor was never stored");
        assert_eq!(state(&registry, "moves").await, "running");
    }

    #[tokio::test]
    async fn one_halted_subscription_leaves_the_others_running() {
        let registry = Registry::memory();
        start(&registry, "a-broken", Fake::new(3, |_, _| Some(Failure::fatal("always"))));
        let healthy = start(&registry, "b-healthy", Fake::new(3, |_, _| None));
        halts(&registry, "a-broken").await;
        assert_eq!(*healthy.handled.lock().unwrap(), ["1", "2", "3"]);
        let statuses = registry.statuses().await.unwrap();
        let states: Vec<(&str, &str)> = statuses.iter().map(|s| (s["id"].as_str().unwrap(), s["state"].as_str().unwrap())).collect();
        assert_eq!(states, [("a-broken", "halted"), ("b-healthy", "running")]);
        assert_eq!((&statuses[1]["event"], &statuses[1]["error"], &statuses[1]["attempts"]), (&Value::Null, &Value::Null, &json!(0)));
    }

    #[tokio::test]
    async fn a_halt_survives_a_restart_and_the_repair_cli_resumes_the_running_task() {
        // A halt once lived in memory only: a restart cleared it, and nothing but a restart lifted it.
        let registry = Registry::memory();
        let fake = start(&registry, "r", Fake::new(4, |e, _| (e == "3").then(|| Failure::fatal("bug"))));
        halts(&registry, "r").await;
        let restarted = registry.restarted();
        restarted.register("r").await;
        assert!(restarted.is_halted("r"), "a restart cleared the halt");
        registry.skip("r", "3").await.unwrap();
        assert!(until(Duration::from_secs(5), || fake.handled.lock().unwrap().len() == 3).await, "the task did not resume");
        assert_eq!(*fake.handled.lock().unwrap(), ["1", "2", "4"], "the skipped event is passed over, the rest goes on");
        assert_eq!(state(&registry, "r").await, "running");
    }

    #[tokio::test]
    async fn lanes_keep_one_key_in_order_and_run_keys_side_by_side() {
        let lanes = Arc::new(Lanes::default());
        let (order, running, peak) = (Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut tasks = Vec::new();
        for i in 0..40u64 {
            let (order, running, peak) = (order.clone(), running.clone(), peak.clone());
            let key = format!("k{}", i % 4);
            tasks.push(tokio::spawn(lanes.queue(&key.clone(), async move {
                peak.fetch_max(running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                // Later steps of a key sleep less, so only the lane keeps them in order.
                tokio::time::sleep(Duration::from_millis(12 - i / 4)).await;
                order.lock().unwrap().push((key, i));
                running.fetch_sub(1, Ordering::SeqCst);
            })));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert!(peak.load(Ordering::SeqCst) > 1, "keys ran one after another");
        let order = order.lock().unwrap().clone();
        for k in 0..4 {
            let seen: Vec<u64> = order.iter().filter(|(key, _)| *key == format!("k{k}")).map(|(_, i)| *i).collect();
            assert_eq!(seen, (0..10).map(|n| n * 4 + k).collect::<Vec<_>>());
        }
        assert!(lanes.tails.lock().unwrap().is_empty(), "finished lanes are dropped");
    }

    /// A feed of events `1..=len`; even ones belong to six keys, odd ones are of a type no handler takes.
    struct Feed {
        len: u64,
        fail: Option<u64>,
        cursor: Arc<Mutex<Option<String>>>,
        saves: Arc<AtomicUsize>,
        seen: Arc<Mutex<Vec<(String, u64)>>>,
        running: AtomicUsize,
        peak: Arc<AtomicUsize>,
    }

    impl Feed {
        fn new(len: u64, fail: Option<u64>) -> Self {
            Self { len, fail, cursor: Arc::default(), saves: Arc::default(), seen: Arc::default(), running: AtomicUsize::new(0), peak: Arc::default() }
        }
    }

    impl Subscription for Feed {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(self.cursor.lock().unwrap().clone())
        }
        async fn feed(&self, after: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            let start = after.map_or(1, |a| a.parse::<u64>().unwrap() + 1);
            Ok(futures::stream::iter((start..=self.len).map(Ok)).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, event: &u64) -> Option<String> {
            event.is_multiple_of(2).then(|| format!("k{}", (event / 2) % 6))
        }
        async fn handle(&self, event: &u64) -> Result<(), Failure> {
            self.peak.fetch_max(self.running.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(3)).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
            if self.fail == Some(*event) {
                return Err(Failure::fatal("boom"));
            }
            self.seen.lock().unwrap().push((self.key(event).unwrap(), *event));
            Ok(())
        }
        async fn save(&self, id: &str) -> Result<(), Failure> {
            self.saves.fetch_add(1, Ordering::SeqCst);
            *self.cursor.lock().unwrap() = Some(id.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_feed_applies_keys_side_by_side_each_in_log_order_and_saves_rarely() {
        let registry = Registry::memory();
        let feed = start(&registry, "pm", Feed::new(120, None));
        assert!(until(Duration::from_secs(3), || feed.cursor.lock().unwrap().as_deref() == Some("120")).await);
        assert!(feed.peak.load(Ordering::SeqCst) > 1, "keys applied one after another");
        let seen = feed.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 60, "an event of a type no handler takes is passed over, not handled");
        for k in 0..6 {
            let ids: Vec<u64> = seen.iter().filter(|(key, _)| *key == format!("k{k}")).map(|(_, id)| *id).collect();
            assert_eq!(ids.len(), 10);
            assert!(ids.is_sorted(), "key k{k} out of log order: {ids:?}");
        }
        assert!(feed.saves.load(Ordering::SeqCst) < 60, "{} cursor saves for 120 events", feed.saves.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_halt_stops_the_feed_before_its_event_and_its_key_goes_no_further() {
        let registry = Registry::memory();
        let feed = start(&registry, "pm", Feed::new(120, Some(40)));
        halts(&registry, "pm").await;
        assert_eq!(registry.halted().await.unwrap()[0]["event"], json!({ "id": "40", "type": "test.ticked" }));
        let saved: u64 = feed.cursor.lock().unwrap().as_deref().unwrap().parse().unwrap();
        assert!(saved < 40, "the cursor moved past the halted event: {saved}");
        assert!(!feed.seen.lock().unwrap().iter().any(|(key, id)| key == "k2" && *id > 40), "its key went on past the halt");
    }

    /// A feed of events `1..=len`, each on its own key; `step` gets the event and which try this is.
    struct Script<F> {
        len: u64,
        tries: Mutex<HashMap<u64, usize>>,
        step: F,
    }

    impl<F, Fut> Subscription for Script<F>
    where
        F: Fn(u64, usize) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Failure>> + Send,
    {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(None)
        }
        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            Ok(futures::stream::iter((1..=self.len).map(Ok)).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, event: &u64) -> Option<String> {
            Some(event.to_string())
        }
        async fn handle(&self, event: &u64) -> Result<(), Failure> {
            let attempt = {
                let mut tries = self.tries.lock().unwrap();
                let tried = tries.entry(*event).or_default();
                *tried += 1;
                *tried
            };
            (self.step)(*event, attempt).await
        }
        async fn save(&self, _: &str) -> Result<(), Failure> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_halt_stays_on_record_when_another_lane_passes_after_it() {
        let registry = Registry::memory();
        let seen = registry.clone();
        let step = move |event: u64, _: usize| {
            let halted = seen.is_halted("lanes");
            async move {
                match event {
                    1 => Err(Failure::fatal("boom")),
                    // The other key loses races until the halt is on record, then passes.
                    _ if !halted => Err(Failure::transient("lost race")),
                    _ => Ok(()),
                }
            }
        };
        start(&registry, "lanes", Script { len: 2, tries: Mutex::default(), step });
        halts(&registry, "lanes").await;
        let halted = registry.halted().await.unwrap();
        assert_eq!(halted.len(), 1, "/health must keep listing the halted subscription");
        assert_eq!(halted[0]["event"], json!({ "id": "1", "type": "test.ticked" }));
        assert_eq!(halted[0]["attempts"], json!(ATTEMPTS));
    }

    #[tokio::test]
    async fn a_halt_while_another_lane_is_mid_write_resumes_after_a_retry() {
        let registry = Registry::memory();
        let (fixed, handled) = (Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())));
        let step = {
            let (fixed, handled) = (fixed.clone(), handled.clone());
            move |event: u64, _: usize| {
                let (fixed, handled) = (fixed.clone(), handled.clone());
                async move {
                    match event {
                        1 if !fixed.load(Ordering::SeqCst) => return Err(Failure::fatal("boom")),
                        // The other lane is still writing when the halt lands.
                        2 => tokio::time::sleep(Duration::from_millis(300)).await,
                        _ => {}
                    }
                    handled.lock().unwrap().push(event);
                    Ok(())
                }
            }
        };
        start(&registry, "mid", Script { len: 3, tries: Mutex::default(), step });
        halts(&registry, "mid").await;
        fixed.store(true, Ordering::SeqCst);
        registry.retry("mid").await.unwrap();
        // No lane may wait for a stop that never comes: the retried event and the rest are handled.
        assert!(until(Duration::from_secs(10), || handled.lock().unwrap().contains(&1) && handled.lock().unwrap().contains(&3)).await, "{:?}", handled.lock().unwrap());
        assert_eq!(state(&registry, "mid").await, "running");
    }

    #[tokio::test]
    async fn a_lane_that_passes_leaves_the_retry_of_another_lane_on_record() {
        let (release, second_try, passed) = (Arc::new(tokio::sync::Notify::new()), Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
        let step = {
            let (release, second_try, passed) = (release.clone(), second_try.clone(), passed.clone());
            move |event: u64, attempt: usize| {
                let (release, second_try, passed) = (release.clone(), second_try.clone(), passed.clone());
                async move {
                    if attempt == 1 {
                        return Err(Failure::fatal("not yet"));
                    }
                    if event == 1 {
                        second_try.store(true, Ordering::SeqCst);
                        release.notified().await;
                    } else {
                        passed.store(true, Ordering::SeqCst);
                    }
                    Ok(())
                }
            }
        };
        let registry = Registry::memory();
        start(&registry, "lanes", Script { len: 2, tries: Mutex::default(), step });
        assert!(until(Duration::from_secs(3), || second_try.load(Ordering::SeqCst) && passed.load(Ordering::SeqCst)).await);
        settle().await;
        let stuck = &registry.statuses().await.unwrap()[0];
        assert_eq!((&stuck["state"], &stuck["event"], &stuck["attempts"]), (&json!("retrying"), &json!({ "id": "1", "type": "test.ticked" }), &json!(1)));
        release.notify_one();
        settle().await;
        let running = &registry.statuses().await.unwrap()[0];
        assert_eq!((&running["state"], &running["event"], &running["attempts"]), (&json!("running"), &Value::Null, &json!(0)));
    }

    #[tokio::test]
    async fn the_attempts_on_record_are_the_real_failures_whatever_came_between() {
        // The count once took in the transient tries: three real failures with outages between read 5.
        let registry = Registry::memory();
        let fake = start(
            &registry,
            "counts",
            Fake::new(2, |e, call| match (e, call) {
                ("1", 0 | 2 | 4) => Some(Failure::fatal("boom")),
                ("1", 1 | 3) => Some(Failure::transient("lost race")),
                _ => None,
            }),
        );
        halts(&registry, "counts").await;
        assert_eq!(fake.calls.load(Ordering::SeqCst), 5, "the third real failure halts, whatever came between");
        assert!(fake.handled.lock().unwrap().is_empty());
        assert_eq!(registry.halted().await.unwrap()[0]["attempts"], json!(ATTEMPTS));
    }

    #[tokio::test]
    async fn a_panicking_handler_is_an_attempt_and_three_of_them_halt_the_subscription() {
        let registry = Registry::memory();
        let fake = start(&registry, "panics", Fake::new(3, |e, _| if e == "2" { panic!("index out of bounds") } else { None }));
        halts(&registry, "panics").await;
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1 + ATTEMPTS);
        assert_eq!((fake.handled.lock().unwrap().clone(), fake.cursor.lock().unwrap().clone()), (vec!["1".to_owned()], Some("1".to_owned())));
        let halted = &registry.halted().await.unwrap()[0];
        assert_eq!((&halted["event"]["id"], &halted["attempts"]), (&json!("2"), &json!(ATTEMPTS)));
        assert_eq!(halted["error"], "panicked: index out of bounds");
    }

    /// A panic payload whose drop panics again; the failure rule reads it as an unreadable error.
    struct Bomb;

    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("the payload blew up");
        }
    }

    #[tokio::test]
    async fn a_panic_whose_payload_panics_again_counts_as_an_attempt_and_the_event_runs_again_until_the_third_halts() {
        let registry = Registry::memory();
        let fake = start(&registry, "dies", Fake::new(3, |e, _| if e == "2" { std::panic::panic_any(Bomb) } else { None }));
        halts(&registry, "dies").await;
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1 + ATTEMPTS, "the event ran again after its task died");
        assert_eq!((fake.handled.lock().unwrap().clone(), fake.cursor.lock().unwrap().clone()), (vec!["1".to_owned()], Some("1".to_owned())));
        let halted = &registry.halted().await.unwrap()[0];
        assert_eq!((&halted["event"]["id"], &halted["attempts"], &halted["error"]), (&json!("2"), &json!(ATTEMPTS), &json!(crate::failure::UNREADABLE_ERROR)));
    }

    /// A feed of events `1..=3` whose key cannot be told for event 2.
    #[derive(Default)]
    struct NoKey {
        handled: Mutex<Vec<u64>>,
        saved: Mutex<Option<String>>,
    }

    impl Subscription for NoKey {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(None)
        }
        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            Ok(futures::stream::iter((1..=3).map(Ok)).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, event: &u64) -> Option<String> {
            assert!(*event != 2, "the payload has no id");
            Some("k".to_owned())
        }
        async fn handle(&self, event: &u64) -> Result<(), Failure> {
            self.handled.lock().unwrap().push(*event);
            Ok(())
        }
        async fn save(&self, id: &str) -> Result<(), Failure> {
            *self.saved.lock().unwrap() = Some(id.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_lane_key_that_cannot_be_told_halts_the_feed_on_its_event() {
        let registry = Registry::memory();
        let feed = start(&registry, "keys", NoKey::default());
        halts(&registry, "keys").await;
        let halted = &registry.halted().await.unwrap()[0];
        assert_eq!((&halted["event"]["id"], &halted["attempts"]), (&json!("2"), &json!(ATTEMPTS)));
        assert!(halted["error"].as_str().unwrap().contains("the payload has no id"), "{halted}");
        assert_eq!((feed.handled.lock().unwrap().clone(), feed.saved.lock().unwrap().clone()), (vec![1], Some("1".to_owned())));
    }

    /// A feed that fails to open as `fail` says for each try, then hands out event 1.
    struct Opens {
        tries: AtomicUsize,
        fail: fn(usize) -> Option<Failure>,
        handled: AtomicUsize,
        quiet: bool,
    }

    impl Opens {
        fn new(fail: fn(usize) -> Option<Failure>) -> Self {
            Self { tries: AtomicUsize::new(0), fail, handled: AtomicUsize::new(0), quiet: false }
        }

        /// A feed with no new event once it opens.
        fn quiet(fail: fn(usize) -> Option<Failure>) -> Self {
            Self { quiet: true, ..Self::new(fail) }
        }
    }

    impl Subscription for Opens {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(Some("41".to_owned()))
        }
        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            match (self.fail)(self.tries.fetch_add(1, Ordering::SeqCst)) {
                Some(failure) => Err(failure),
                None if self.quiet => Ok(futures::stream::pending().boxed()),
                None => Ok(futures::stream::iter([Ok(42)]).chain(futures::stream::pending()).boxed()),
            }
        }
        fn key(&self, _: &u64) -> Option<String> {
            Some("k".to_owned())
        }
        async fn handle(&self, _: &u64) -> Result<(), Failure> {
            self.handled.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn save(&self, _: &str) -> Result<(), Failure> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_read_that_fails_for_another_reason_than_an_outage_halts_after_three_tries_at_the_cursor() {
        // A halted read once showed no event at all, so `/health` could not say where the feed stood.
        let registry = Registry::memory();
        let broken = start(&registry, "feed", Opens::new(|_| Some(Failure::fatal("the cursor is no event id of this store"))));
        halts(&registry, "feed").await;
        assert_eq!(broken.tries.load(Ordering::SeqCst), ATTEMPTS, "a halted read is not tried again before a repair");
        let halted = &registry.halted().await.unwrap()[0];
        assert_eq!((&halted["event"], &halted["attempts"]), (&json!({ "id": "41", "type": READ_AFTER }), &json!(ATTEMPTS)));
        assert!(halted["error"].as_str().unwrap().contains("no event id"));
    }

    #[tokio::test]
    async fn a_store_that_closes_the_feed_again_and_again_is_retried_for_ever_and_never_halts() {
        // A store that restarts closes every stream; once that counted, three restarts halted every subscription.
        let registry = Registry::memory();
        let away = start(&registry, "feed", Opens::new(|n| (n < 8).then(|| Failure::transient("server is shutting down"))));
        assert!(until(Duration::from_secs(3), || away.handled.load(Ordering::SeqCst) == 1).await);
        assert_eq!((state(&registry, "feed").await.as_str(), away.tries.load(Ordering::SeqCst)), ("running", 9));
    }

    #[tokio::test]
    async fn a_read_retried_after_an_outage_shows_as_retrying_after_the_cursor() {
        let registry = Registry::memory();
        start(&registry, "feed", Opens::new(|_| Some(Failure::transient("connection refused"))));
        settle().await;
        let entry = &registry.statuses().await.unwrap()[0];
        assert_eq!((&entry["state"], &entry["event"], &entry["attempts"]), (&json!("retrying"), &json!({ "id": "41", "type": READ_AFTER }), &json!(0)));
    }

    #[tokio::test]
    async fn a_quiet_feed_runs_again_once_the_store_is_back_but_a_counted_read_stays_on_record() {
        let registry = Registry::memory();
        start(&registry, "outage", Opens::quiet(|n| (n < 2).then(|| Failure::transient("connection refused"))));
        start(&registry, "broken", Opens::quiet(|n| (n < 2).then(|| Failure::fatal("no such column"))));
        let mut reopened = false;
        for _ in 0..50 {
            reopened = state(&registry, "outage").await == "running";
            if reopened {
                break;
            }
            settle().await;
        }
        assert!(reopened, "the feed reopened but stayed retrying");
        assert_eq!(state(&registry, "broken").await, "retrying", "a counted read is forgiven only by an event that gets through");
    }

    /// A feed that hands out event 1 once and then panics on every read.
    #[derive(Default)]
    struct Breaks {
        cursor: Mutex<Option<String>>,
        opened: AtomicUsize,
        handled: AtomicUsize,
    }

    impl Subscription for Breaks {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(self.cursor.lock().unwrap().clone())
        }
        async fn feed(&self, after: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            let first = futures::stream::iter(after.is_none().then_some(Ok(1)));
            Ok(first.chain(futures::stream::poll_fn(|_| -> std::task::Poll<Option<Result<u64, Failure>>> { panic!("no such column") })).boxed())
        }
        fn key(&self, _: &u64) -> Option<String> {
            Some("k".to_owned())
        }
        async fn handle(&self, _: &u64) -> Result<(), Failure> {
            self.handled.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn save(&self, id: &str) -> Result<(), Failure> {
            *self.cursor.lock().unwrap() = Some(id.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_feed_that_panics_while_it_is_read_halts_instead_of_ending_its_task_unseen() {
        let registry = Registry::memory();
        let breaks = start(&registry, "breaks", Breaks::default());
        halts(&registry, "breaks").await;
        // The read is tried as often as a step; a panic in the loop is a counted read failure.
        assert_eq!(breaks.handled.load(Ordering::SeqCst), 1);
        let halted = &registry.halted().await.unwrap()[0];
        assert_eq!((&halted["event"]["type"], &halted["attempts"], &halted["error"]), (&json!(READ_AFTER), &json!(ATTEMPTS), &json!("panicked: no such column")));
    }

    /// Event 1 never finishes; 2..=3000 each on their own key finish at once. Up to `WINDOW`
    /// events (the open one included) wait behind it, never more, and the cursor stays before 1.
    struct Stuck {
        handled: Arc<AtomicUsize>,
        open: Arc<AtomicUsize>,
        most_open: Arc<AtomicUsize>,
        cursor: Arc<Mutex<Option<String>>>,
    }

    impl Subscription for Stuck {
        type Event = u64;

        fn position(event: &u64) -> (String, String) {
            (event.to_string(), "io.esdm.test.ticked".to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(None)
        }
        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<u64, Failure>>, Failure> {
            Ok(futures::stream::iter((1..=3000).map(Ok)).chain(futures::stream::pending()).boxed())
        }
        fn key(&self, event: &u64) -> Option<String> {
            Some(event.to_string())
        }
        async fn handle(&self, event: &u64) -> Result<(), Failure> {
            let open = self.open.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_open.fetch_max(open, Ordering::SeqCst);
            if *event == 1 {
                futures::future::pending::<()>().await;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
            self.open.fetch_sub(1, Ordering::SeqCst);
            self.handled.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn save(&self, position: &str) -> Result<(), Failure> {
            *self.cursor.lock().unwrap() = Some(position.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_window_lets_1024_handled_events_wait_behind_one_open() {
        let registry = Registry::memory();
        let stuck = Stuck { handled: Arc::default(), open: Arc::default(), most_open: Arc::default(), cursor: Arc::default() };
        let (handled, most_open, cursor) = (stuck.handled.clone(), stuck.most_open.clone(), stuck.cursor.clone());
        start(&registry, "stuck", stuck);
        assert!(until(Duration::from_secs(10), || handled.load(Ordering::SeqCst) >= WINDOW - 1).await, "handled {}", handled.load(Ordering::SeqCst));
        settle().await;
        assert_eq!(handled.load(Ordering::SeqCst), WINDOW - 1, "events waiting behind the open one");
        assert!(most_open.load(Ordering::SeqCst) <= IN_FLIGHT, "at most IN_FLIGHT events open at once");
        assert_eq!(*cursor.lock().unwrap(), None, "the cursor never passes the open event");
        assert_eq!((IN_FLIGHT, WINDOW), (16, 1024));
    }
}
