//! Threads commit, subscribe and drop, also from inside a callback. The first listener of each
//! emitter is its witness: it stays, so its calls give the order in which the emitter sent.

use loro_common::ContainerID;
use loro_delta::DeltaItem;
use loro_internal::{
    event::Diff, handler::ValueOrHandler, DiffEvent, HandlerTrait, LoroDoc, LoroValue, Subscription,
};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering::SeqCst},
        mpsc, Arc, Mutex,
    },
    thread,
    time::Duration,
};

const LISTS: [&str; 2] = ["a", "b"];
const STANDS_STILL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Emitter {
    Root,
    List(usize),
}

const EMITTERS: [Emitter; 3] = [Emitter::Root, Emitter::List(0), Emitter::List(1)];

/// What a listener does in its first call. `other_thread`: a second thread does it while the
/// callback waits for that thread.
#[derive(Debug, Clone, Copy)]
enum Action {
    Nothing,
    Subscribe {
        to: Emitter,
        other_thread: bool,
    },
    SubscribeAndDrop {
        to: Emitter,
        other_thread: bool,
    },
    DropSelf {
        other_thread: bool,
    },
    /// Only for a listener of the root: its commits are queued, whatever the event holds.
    Commit {
        list: usize,
    },
    Panic,
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Commit { list: usize },
    Subscribe { to: Emitter, action: Action },
    Drop { nth: usize },
}

#[derive(Debug, Clone)]
struct Plan {
    emitters: Vec<Emitter>,
    first: Vec<(Emitter, Action)>,
    threads: Vec<Vec<Step>>,
}

type Batch = Vec<(usize, i64)>;

struct Call {
    start: u64,
    end: u64,
    batch: Batch,
}

#[derive(Clone, Copy, PartialEq)]
enum From {
    Thread,
    Callback,
    ThreadBesideCallback,
}

struct Listener {
    to: Emitter,
    from: From,
    insert_start: u64,
    insert_end: AtomicU64,
    dropped: Mutex<Option<(u64, u64)>>,
    calls: Mutex<Vec<Call>>,
    acted: AtomicBool,
    sub: Mutex<Option<Subscription>>,
}

struct PlannedPanic;

struct World {
    doc: LoroDoc,
    clock: AtomicU64,
    next_value: AtomicI64,
    committed: Mutex<Vec<(usize, i64)>>,
    commits_in_callback: AtomicUsize,
    panicked: Mutex<BTreeSet<Batch>>,
    listeners: Mutex<Vec<Arc<Listener>>>,
}

fn batch_of(event: &DiffEvent) -> Batch {
    let mut batch = vec![];
    for container in &event.event_meta.diff {
        let ContainerID::Root { name, .. } = &container.id else {
            panic!("unexpected container {:?}", container.id)
        };
        let list = LISTS.iter().position(|x| *x == name.as_str()).unwrap();
        let Diff::List(delta) = &container.diff else {
            panic!("unexpected diff {:?}", container.diff)
        };
        for item in delta.iter() {
            if let DeltaItem::Replace { value, .. } = item {
                for v in value.iter() {
                    let ValueOrHandler::Value(LoroValue::I64(v)) = v else {
                        panic!("unexpected value {v:?}")
                    };
                    batch.push((list, *v));
                }
            }
        }
    }
    batch.sort();
    batch
}

fn on(other_thread: bool, f: impl FnOnce() + Send + 'static) {
    if other_thread {
        thread::spawn(f).join().unwrap()
    } else {
        f()
    }
}

impl World {
    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, SeqCst)
    }

    fn commit(&self, list: usize) {
        let value = self.next_value.fetch_add(1, SeqCst);
        self.committed.lock().unwrap().push((list, value));
        self.doc.get_list(LISTS[list]).insert(0, value).unwrap();
        self.doc.commit_then_renew();
    }

    fn subscribe(self: &Arc<Self>, to: Emitter, action: Action, from: From) -> Arc<Listener> {
        let listener = Arc::new(Listener {
            to,
            from,
            insert_start: self.tick(),
            insert_end: AtomicU64::new(u64::MAX),
            dropped: Mutex::new(None),
            calls: Mutex::new(vec![]),
            acted: AtomicBool::new(false),
            sub: Mutex::new(None),
        });
        self.listeners.lock().unwrap().push(listener.clone());
        let (world, me) = (self.clone(), listener.clone());
        let callback =
            Arc::new(move |event: DiffEvent| world.called(&me, action, batch_of(&event)));
        let sub = match to {
            Emitter::Root => self.doc.subscribe_root(callback),
            Emitter::List(i) => self
                .doc
                .subscribe(&self.doc.get_list(LISTS[i]).id(), callback),
        };
        listener.insert_end.store(self.tick(), SeqCst);
        *listener.sub.lock().unwrap() = Some(sub);
        listener
    }

    fn called(self: &Arc<Self>, me: &Arc<Listener>, action: Action, batch: Batch) {
        let nth = {
            let mut calls = me.calls.lock().unwrap();
            calls.push(Call {
                start: self.tick(),
                end: u64::MAX,
                batch: batch.clone(),
            });
            calls.len() - 1
        };
        thread::sleep(Duration::from_micros(200));
        let first = !me.acted.swap(true, SeqCst);
        if first {
            self.act(me, action);
        }
        me.calls.lock().unwrap()[nth].end = self.tick();
        if first && matches!(action, Action::Panic) {
            self.panicked.lock().unwrap().insert(batch);
            resume_unwind(Box::new(PlannedPanic));
        }
    }

    fn act(self: &Arc<Self>, me: &Arc<Listener>, action: Action) {
        let (world, me) = (self.clone(), me.clone());
        let from = |other_thread| {
            if other_thread {
                From::ThreadBesideCallback
            } else {
                From::Callback
            }
        };
        match action {
            Action::Nothing | Action::Panic => {}
            Action::Subscribe { to, other_thread } => on(other_thread, move || {
                world.subscribe(to, Action::Nothing, from(other_thread));
            }),
            Action::SubscribeAndDrop { to, other_thread } => on(other_thread, move || {
                let listener = world.subscribe(to, Action::Nothing, from(other_thread));
                world.drop_listener(&listener);
            }),
            Action::DropSelf { other_thread } => on(other_thread, move || world.drop_listener(&me)),
            Action::Commit { list } => {
                self.commits_in_callback.fetch_add(1, SeqCst);
                self.commit(list)
            }
        }
    }

    fn drop_listener(&self, listener: &Listener) {
        let taken = listener.sub.lock().unwrap().take();
        if let Some(sub) = taken {
            let start = self.tick();
            drop(sub);
            *listener.dropped.lock().unwrap() = Some((start, self.tick()));
        }
    }

    fn step(self: &Arc<Self>, step: Step, witnesses: usize) {
        match step {
            Step::Commit { list } => self.commit(list),
            Step::Subscribe { to, action } => {
                self.subscribe(to, action, From::Thread);
            }
            Step::Drop { nth } => {
                let listener = {
                    let listeners = self.listeners.lock().unwrap();
                    let others = &listeners[witnesses..];
                    match others.len() {
                        0 => return,
                        n => others[nth % n].clone(),
                    }
                };
                self.drop_listener(&listener);
            }
        }
    }
}

/// How often each situation came.
#[derive(Debug, Default, Clone, Copy)]
struct Seen {
    insert_beside_sending: usize,
    insert_inside_callback: usize,
    drop_while_sending: usize,
    callback_panics: usize,
    commit_inside_callback: usize,
}

/// Runs `f`; `Ok(true)` = a planned panic went through it.
fn planned(f: impl FnOnce()) -> Result<bool, String> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(()) => Ok(false),
        Err(e) if e.is::<PlannedPanic>() => Ok(true),
        Err(e) => Err(e
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_else(|| "a panic without text".into())),
    }
}

type Report = (usize, Result<bool, String>);

/// Receives until `threads` threads have ended (they drop their sender).
fn wait(reports: mpsc::Receiver<Report>) -> Result<(), String> {
    loop {
        match reports.recv_timeout(STANDS_STILL) {
            Ok((_, Ok(_))) => {}
            Ok((t, Err(e))) => return Err(format!("thread {t} panicked: {e}")),
            Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                return Err(format!("a thread stands still for {STANDS_STILL:?}"))
            }
        }
    }
}

fn run(plan: &Plan) -> Result<Seen, String> {
    let world = Arc::new(World {
        doc: LoroDoc::new_auto_commit(),
        clock: AtomicU64::new(0),
        next_value: AtomicI64::new(0),
        committed: Default::default(),
        commits_in_callback: Default::default(),
        panicked: Default::default(),
        listeners: Default::default(),
    });
    for to in &plan.emitters {
        world.subscribe(*to, Action::Nothing, From::Thread);
    }
    for (to, action) in &plan.first {
        world.subscribe(*to, *action, From::Thread);
    }
    let begin = world.tick();
    let witnesses = plan.emitters.len();

    let (tx, rx) = mpsc::channel();
    for (t, steps) in plan.threads.iter().cloned().enumerate() {
        let (tx, world) = (tx.clone(), world.clone());
        thread::spawn(move || {
            for step in steps {
                let result = planned(|| world.step(step, witnesses));
                let _ = tx.send((t, result));
            }
        });
    }
    drop(tx);
    let mut result = wait(rx);

    if result.is_ok() {
        // Two rounds without a panic: the queue is empty, and a listener that should be gone
        // had two events to show that it is not.
        let (tx, rx) = mpsc::channel();
        let (t, last) = (plan.threads.len(), world.clone());
        thread::spawn(move || {
            let mut quiet = 0;
            while quiet < 2 {
                let mut panicked = false;
                for list in 0..LISTS.len() {
                    let result = planned(|| last.commit(list));
                    panicked |= result != Ok(false);
                    let stop = result.is_err();
                    let _ = tx.send((t, result));
                    if stop {
                        return;
                    }
                }
                quiet = if panicked { 0 } else { quiet + 1 };
            }
        });
        result = wait(rx);
    }

    let result = result.and_then(|()| check(plan, &world, begin));
    if result.is_err() {
        // The threads may still hold locks of the document, so nothing of it may be dropped.
        std::mem::forget(world);
    } else {
        // The callbacks hold the world, and the document in it holds the callbacks.
        let listeners = std::mem::take(&mut *world.listeners.lock().unwrap());
        for listener in &listeners {
            drop(listener.sub.lock().unwrap().take());
        }
    }
    result
}

fn check(plan: &Plan, world: &World, begin: u64) -> Result<Seen, String> {
    let listeners = world.listeners.lock().unwrap();
    let panicked = world.panicked.lock().unwrap();
    let mut seen = Seen {
        callback_panics: panicked.len(),
        commit_inside_callback: world.commits_in_callback.load(SeqCst),
        ..Default::default()
    };

    let mut batches: BTreeSet<Batch> = panicked.clone();
    for witness in &listeners[..plan.emitters.len()] {
        batches.extend(
            witness
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.batch.clone()),
        );
    }
    let mut sent: Vec<_> = batches.iter().flatten().copied().collect();
    sent.sort();
    let mut committed = world.committed.lock().unwrap().clone();
    committed.retain(|(list, _)| {
        plan.emitters.contains(&Emitter::Root) || plan.emitters.contains(&Emitter::List(*list))
    });
    committed.sort();
    // A batch can also hold values of a list that has no witness.
    sent.retain(|v| committed.binary_search(v).is_ok());
    if sent != committed {
        return Err(format!("committed {committed:?}, but sent {sent:?}"));
    }

    for (w, emitter) in plan.emitters.iter().enumerate() {
        let starts: Vec<u64>;
        let index: BTreeMap<Batch, usize>;
        {
            let calls = listeners[w].calls.lock().unwrap();
            starts = calls.iter().map(|c| c.start).collect();
            index = calls
                .iter()
                .enumerate()
                .map(|(j, c)| (c.batch.clone(), j))
                .collect();
        }
        if index.len() != starts.len() {
            return Err(format!("the witness of {emitter:?} got an event twice"));
        }
        for batch in &batches {
            let concerned = match emitter {
                Emitter::Root => true,
                Emitter::List(i) => batch.iter().any(|(list, _)| list == i),
            };
            if concerned && !panicked.contains(batch) && !index.contains_key(batch) {
                return Err(format!("the witness of {emitter:?} did not get {batch:?}"));
            }
        }
        let mut ends = vec![0; starts.len()];
        let mine: Vec<_> = listeners.iter().filter(|l| l.to == *emitter).collect();
        for listener in &mine {
            for call in listener.calls.lock().unwrap().iter() {
                let Some(&j) = index.get(&call.batch) else {
                    return Err(format!("{emitter:?}: {:?} passed the witness", call.batch));
                };
                ends[j] = ends[j].max(call.end);
            }
        }
        for (n, listener) in mine.iter().enumerate() {
            let got: Vec<usize> = listener
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|c| index[&c.batch])
                .collect();
            let who = format!("listener {n} of {emitter:?}, which got {got:?}");
            if got.windows(2).any(|w| w[0] >= w[1]) {
                return Err(format!("{who}: twice or in a wrong order"));
            }
            let insert = (listener.insert_start, listener.insert_end.load(SeqCst));
            let dropped = *listener.dropped.lock().unwrap();
            for j in 0..starts.len() {
                let previous_end = if j == 0 { begin } else { ends[j - 1] };
                let late = starts[j] < insert.0;
                let gone = dropped.is_some_and(|(_, end)| end < previous_end);
                let there = insert.1 < previous_end;
                let stays = match dropped {
                    None => true,
                    Some((start, _)) => starts.get(j + 1).is_some_and(|next| *next < start),
                };
                let excused = index.iter().any(|(b, i)| *i == j && panicked.contains(b));
                if got.contains(&j) && (late || gone) {
                    return Err(format!("{who}: event {j} was sent before its insert or after its drop (insert {insert:?}, drop {dropped:?})"));
                }
                if !got.contains(&j) && there && stays && !excused {
                    return Err(format!(
                        "{who}: lost event {j} (insert {insert:?}, drop {dropped:?})"
                    ));
                }
            }
            let during = |(start, end): (u64, u64)| {
                (0..starts.len()).any(|j| starts[j] < start && end < ends[j])
            };
            if during(insert) {
                match listener.from {
                    From::Callback => seen.insert_inside_callback += 1,
                    _ => seen.insert_beside_sending += 1,
                }
            }
            seen.drop_while_sending += dropped.is_some_and(during) as usize;
        }
    }
    Ok(seen)
}

fn draw(rng: &mut StdRng) -> Plan {
    let mask = rng.gen_range(1..8);
    let emitters: Vec<_> = (0..3)
        .filter(|i| mask >> i & 1 == 1)
        .map(|i| EMITTERS[i])
        .collect();
    fn listener(rng: &mut StdRng, emitters: &[Emitter]) -> (Emitter, Action) {
        let mut any = |rng: &mut StdRng| emitters[rng.gen_range(0..emitters.len())];
        let (listens, to, other_thread) = (any(rng), any(rng), rng.gen());
        let action = match rng.gen_range(0..7) {
            0 => Action::Subscribe { to, other_thread },
            1 => Action::SubscribeAndDrop { to, other_thread },
            2 => Action::DropSelf { other_thread },
            3 if listens == Emitter::Root => Action::Commit {
                list: rng.gen_range(0..LISTS.len()),
            },
            4 => Action::Panic,
            _ => Action::Nothing,
        };
        (listens, action)
    }
    let first = (0..rng.gen_range(0..3))
        .map(|_| listener(rng, &emitters))
        .collect();
    let threads = (0..rng.gen_range(1..=4))
        .map(|_| {
            (0..rng.gen_range(1..=8))
                .map(|_| match rng.gen_range(0..10) {
                    0..=3 => Step::Commit {
                        list: rng.gen_range(0..LISTS.len()),
                    },
                    4..=7 => {
                        let (to, action) = listener(rng, &emitters);
                        Step::Subscribe { to, action }
                    }
                    _ => Step::Drop {
                        nth: rng.gen_range(0..32),
                    },
                })
                .collect()
        })
        .collect();
    Plan {
        emitters,
        first,
        threads,
    }
}

fn fixed() -> Vec<(String, Plan)> {
    let commit = Step::Commit { list: 0 };
    let to = Emitter::List(0);
    let mut cases = vec![(
        "one thread commits in a loop, another subscribes and drops in a loop".to_string(),
        Plan {
            emitters: vec![to],
            first: vec![],
            threads: vec![
                vec![commit; 100],
                (0..100)
                    .flat_map(|nth| {
                        let action = Action::Nothing;
                        [Step::Subscribe { to, action }, Step::Drop { nth }]
                    })
                    .collect(),
            ],
        },
    )];
    let mut actions = vec![(to, Action::Nothing), (to, Action::Panic)];
    for other_thread in [false, true] {
        actions.push((to, Action::Subscribe { to, other_thread }));
        actions.push((to, Action::SubscribeAndDrop { to, other_thread }));
        actions.push((to, Action::DropSelf { other_thread }));
    }
    for list in 0..LISTS.len() {
        actions.push((Emitter::Root, Action::Commit { list }));
    }
    for (listens, action) in actions {
        cases.push((
            format!("in its first call a listener of {listens:?} does {action:?}"),
            Plan {
                emitters: vec![listens],
                // The last listener shows that the ones after the acting one keep their place.
                first: vec![(listens, action), (listens, Action::Nothing)],
                threads: vec![vec![commit; 3]],
            },
        ));
    }
    cases
}

/// Each listener gets exactly the events from its insert to its drop, each one once, and no
/// thread stands still.
#[test]
fn each_listener_gets_the_events_from_its_insert_to_its_drop() {
    let drawn: u64 = std::env::var("LISTENER_CASES").map_or(100, |n| n.parse().unwrap());
    let mut cases = fixed();
    cases.extend((0..drawn).map(|i| {
        let plan = draw(&mut StdRng::seed_from_u64(i));
        (format!("drawn {i}"), plan)
    }));

    let (next, failures) = (AtomicUsize::new(0), Mutex::new(vec![]));
    let total = Mutex::new(Seen::default());
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| loop {
                let Some((name, plan)) = cases.get(next.fetch_add(1, SeqCst)) else {
                    return;
                };
                match run(plan) {
                    Ok(seen) => {
                        let mut total = total.lock().unwrap();
                        total.insert_beside_sending += seen.insert_beside_sending;
                        total.insert_inside_callback += seen.insert_inside_callback;
                        total.drop_while_sending += seen.drop_while_sending;
                        total.callback_panics += seen.callback_panics;
                        total.commit_inside_callback += seen.commit_inside_callback;
                    }
                    Err(e) => {
                        let mut failures = failures.lock().unwrap();
                        eprintln!("RED {name}: {e}\n    {plan:?}");
                        failures.push(name.clone());
                        // The fixed cases all run, so that each names its own fault.
                        if failures.len() >= 20 {
                            next.store(cases.len(), SeqCst);
                        }
                    }
                }
            });
        }
    });

    let (failures, seen) = (failures.into_inner().unwrap(), total.into_inner().unwrap());
    println!("{} cases, {} red, {seen:?}", cases.len(), failures.len());
    assert!(failures.is_empty(), "red cases: {failures:#?}");
    assert!(
        seen.insert_beside_sending > 0
            && seen.insert_inside_callback > 0
            && seen.drop_while_sending > 0
            && seen.callback_panics > 0
            && seen.commit_inside_callback > 0,
        "a situation never came: {seen:?}"
    );
}
