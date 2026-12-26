//! A trimmed (shallow) document gets data that starts before, at and after its trim. An edit that
//! builds on trimmed history gives an error, and the rest of the data still comes in: the document
//! equals an untrimmed twin that got only this rest.

use loro_common::ID;
use loro_internal::{
    cursor::PosType, encoding::ExportMode, version::Frontiers, LoroDoc, LoroError, ToJson,
    VersionVector,
};
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde_json::json;
use std::{
    collections::BTreeMap,
    mem::ManuallyDrop,
    panic::{catch_unwind, AssertUnwindSafe},
};

const DEVICES: usize = 3;

#[derive(Debug, Clone, Copy)]
enum Step {
    Write { device: usize, kind: u8, ops: u8 },
    Tell { from: usize, to: usize },
}

/// Versions are named by device and the number of steps done.
type At = (usize, usize);

#[derive(Debug, Clone, Copy)]
enum Data {
    Snapshot,
    /// The updates since that version, or since the beginning.
    Since(Option<At>),
    /// The updates since what the receiver holds.
    Unknown,
}

#[derive(Debug, Clone)]
struct Case {
    steps: Vec<Step>,
    receiver: At,
    /// The receiver is trimmed at the version of its device after this many steps.
    trimmed: Option<usize>,
    detached: bool,
    sender: usize,
    sender_trimmed: Option<usize>,
    data: Data,
}

fn write(doc: &LoroDoc, kind: u8, ops: u8) {
    for i in 0..ops {
        let text = doc.get_text("text");
        let list = doc.get_list("list");
        match (kind + i) % 5 {
            0 => doc.get_map("map").insert("key", i as i32).unwrap(),
            1 if text.len_unicode() > 0 => text.delete(0, 1, PosType::Unicode).unwrap(),
            2 if !list.is_empty() => list.delete(0, 1).unwrap(),
            3 => list.insert(list.len(), i as i32).unwrap(),
            _ => text
                .insert(text.len_unicode() / 2, "ab", PosType::Unicode)
                .unwrap(),
        }
    }
    doc.commit_then_renew();
}

/// Every edit of `doc` that a trim at `root` keeps comes after `root`. Loro also trims at other
/// versions, but cannot always read the result.
fn may_trim_at(doc: &LoroDoc, root: &Frontiers) -> bool {
    let below = doc.frontiers_to_vv(root).unwrap();
    let kept = doc.oplog_vv();
    let mut kept = kept.sub_iter(&below);
    !root.is_empty()
        && kept.all(|span| {
            let first = Frontiers::from_id(ID::new(span.peer, span.counter.start));
            doc.frontiers_to_vv(&first).unwrap().includes_vv(&below)
        })
}

fn trimmed_copy(doc: &LoroDoc, at: Option<&Frontiers>, peer: u64) -> LoroDoc {
    let trimmed = at.and_then(|at| {
        let snapshot = doc.export(ExportMode::shallow_snapshot(at)).ok()?;
        let root = LoroDoc::decode_import_blob_meta(&snapshot, true).unwrap();
        may_trim_at(doc, &root.start_frontiers).then_some(snapshot)
    });
    let snapshot = trimmed.unwrap_or_else(|| doc.export(ExportMode::Snapshot).unwrap());
    let copy = LoroDoc::new_auto_commit();
    copy.import(&snapshot).unwrap();
    copy.set_peer_id(peer).unwrap();
    copy
}

fn start(doc: &LoroDoc) -> VersionVector {
    VersionVector::from_im_vv(&doc.shallow_since_vv())
}

/// Without the empty containers: a read alone makes them.
fn content(
    doc: &LoroDoc,
) -> (
    VersionVector,
    Frontiers,
    BTreeMap<String, serde_json::Value>,
) {
    let mut value = doc.get_deep_value().to_json_value();
    let value = std::mem::take(value.as_object_mut().unwrap());
    let filled = value
        .into_iter()
        .filter(|(_, v)| ![json!({}), json!([]), json!("")].contains(v));
    (doc.oplog_vv(), doc.oplog_frontiers(), filled.collect())
}

macro_rules! same {
    ($a:expr, $b:expr, $what:expr) => {{
        let (a, b) = ($a, $b);
        if a != b {
            return Err(format!("{}: {a:?} != {b:?}", $what));
        }
    }};
}

/// The situations that the case met.
fn run(case: &Case) -> Result<Vec<&'static str>, String> {
    let devices: Vec<_> = (1..=DEVICES as u64)
        .map(|peer| {
            let doc = LoroDoc::new_auto_commit();
            doc.set_peer_id(peer).unwrap();
            doc
        })
        .collect();
    let mut versions = vec![vec![Default::default(); DEVICES]];
    let mut twin = None;
    for (n, step) in case.steps.iter().enumerate() {
        match *step {
            Step::Write { device, kind, ops } => write(&devices[device], kind, ops),
            Step::Tell { from, to } => {
                let updates = devices[from]
                    .export(ExportMode::updates(&devices[to].oplog_vv()))
                    .unwrap();
                devices[to].import(&updates).unwrap();
            }
        }
        versions.push(devices.iter().map(|d| d.oplog_frontiers()).collect());
        if case.receiver.1 == n + 1 {
            twin = Some(trimmed_copy(&devices[case.receiver.0], None, 12));
        }
    }
    let twin = twin.expect("the receiver is a version of the history");
    let trim = case.trimmed.map(|n| &versions[n][case.receiver.0]);
    // An import that panics leaves poisoned locks, and dropping those aborts the test.
    let receiver = ManuallyDrop::new(trimmed_copy(&twin, trim, 11));
    let trim = case.sender_trimmed.map(|n| &versions[n][case.sender]);
    let sender = trimmed_copy(&devices[case.sender], trim, 13);

    let since = match case.data {
        Data::Snapshot | Data::Since(None) => VersionVector::default(),
        Data::Since(Some((device, n))) => {
            let at = &versions[n][device];
            devices[device].frontiers_to_vv(at).unwrap()
        }
        Data::Unknown => receiver.oplog_vv(),
    };
    let mode = match case.data {
        Data::Snapshot => ExportMode::Snapshot,
        _ => ExportMode::updates(&since),
    };
    let data = sender.export(mode).unwrap();

    let (held, trimmed) = (receiver.oplog_vv(), start(&receiver));
    let mut sent_from = since.clone();
    sent_from.extend_to_include_vv(start(&sender).iter());
    let mut met = vec![];
    let (mut refused, mut overlap, mut unknown) = (false, false, vec![]);
    for span in sender.oplog_vv().sub_iter(&sent_from) {
        for id in (span.counter.start..span.counter.end).map(|c| ID::new(span.peer, c)) {
            if held.includes_id(id) {
                overlap = true;
                continue;
            }
            let oplog = devices[case.sender].oplog().lock();
            let deps = oplog.get_deps_of(id).unwrap();
            if !trimmed.is_empty() && deps.is_empty() {
                refused = true;
            } else if deps.iter().any(|dep| trimmed.includes_id(dep)) {
                refused = true;
                if twin.frontiers_to_vv(&deps).as_ref() == Some(&trimmed) {
                    met.push("builds exactly on the version below the trim");
                }
            } else {
                unknown.push((id, deps));
            }
        }
    }
    // The version after the edits that can come in: all that they build on is there.
    let mut good_end = held.clone();
    while let Some(n) = unknown.iter().position(|(id, deps)| {
        good_end.get(&id.peer).copied().unwrap_or(0) == id.counter
            && deps.iter().all(|dep| good_end.includes_id(dep))
    }) {
        good_end.set_last(unknown.swap_remove(n).0);
    }
    let good = good_end != held;

    if case.detached {
        receiver.detach();
        twin.detach();
    }
    let imported = catch_unwind(AssertUnwindSafe(|| receiver.import(&data)))
        .map_err(|_| "the import panicked".to_string())?;
    if case.detached {
        receiver.checkout_to_latest();
    }
    if refused {
        met.push("refused");
        same!(
            imported,
            Err(LoroError::ImportUpdatesThatDependsOnOutdatedVersion),
            "import"
        );
        // A detached document takes nothing of such data.
        if good && !case.detached {
            met.push("refused with a good part");
            let good_part: Vec<_> = good_end.sub_iter(&held).collect();
            let good_part = devices[case.sender]
                .export(ExportMode::updates_in_range(good_part))
                .unwrap();
            twin.import(&good_part).unwrap();
            same!(receiver.oplog_vv(), good_end, "the version after the error");
        } else {
            same!(receiver.oplog_vv(), held, "the version after the error");
        }
        twin.checkout_to_latest();
        same!(content(&receiver), content(&twin), "after the error");
    } else {
        let status = twin.import(&data).unwrap();
        if trimmed.is_empty() {
            met.push("not trimmed");
        } else if status.pending.is_some() {
            met.push("waits for missing data");
        } else if good {
            met.push("accepted");
            if overlap {
                met.push("accepted, starts before what it holds");
            }
        }
        same!(imported, Ok(status), "import");
        twin.checkout_to_latest();
        same!(content(&receiver), content(&twin), "after the import");
    }
    twin.checkout_to_latest();
    met.sort();
    met.dedup();

    write(&twin, 0, 3);
    let updates = twin
        .export(ExportMode::updates(&receiver.oplog_vv()))
        .unwrap();
    let status = receiver.import(&updates).map_err(|e| e.to_string())?;
    same!(status.pending, None, "the next good import");
    write(&receiver, 3, 3);
    twin.import(
        &receiver
            .export(ExportMode::updates(&twin.oplog_vv()))
            .unwrap(),
    )
    .unwrap();
    same!(content(&receiver), content(&twin), "after the next edits");
    drop(ManuallyDrop::into_inner(receiver));
    Ok(met)
}

fn draw(rng: &mut StdRng) -> Case {
    let steps: Vec<_> = (0..rng.gen_range(2..16))
        .map(|_| {
            let device = rng.gen_range(0..DEVICES);
            if rng.gen() {
                Step::Write {
                    device,
                    kind: rng.gen_range(0..5),
                    // Only an edit of one op can have another edit directly beside it.
                    ops: if rng.gen() { 1 } else { rng.gen_range(2..4) },
                }
            } else {
                Step::Tell {
                    from: device,
                    to: (device + rng.gen_range(1..DEVICES)) % DEVICES,
                }
            }
        })
        .collect();
    let receiver = (rng.gen_range(0..DEVICES), rng.gen_range(1..=steps.len()));
    Case {
        receiver,
        trimmed: rng
            .gen_bool(0.8)
            .then(|| rng.gen_range(receiver.1.saturating_sub(4).max(1)..=receiver.1)),
        detached: rng.gen_bool(0.2),
        sender: rng.gen_range(0..DEVICES),
        sender_trimmed: rng.gen_bool(0.3).then(|| rng.gen_range(1..=steps.len())),
        data: match rng.gen_range(0..4) {
            0 => Data::Snapshot,
            1 => Data::Since(None),
            2 => Data::Since(Some((
                rng.gen_range(0..DEVICES),
                rng.gen_range(0..=steps.len()),
            ))),
            _ => Data::Unknown,
        },
        steps,
    }
}

fn fixed() -> Vec<(String, Case)> {
    let write = |device| Step::Write {
        device,
        kind: 4,
        ops: 2,
    };
    let one_op = Step::Write {
        device: 1,
        kind: 0,
        ops: 1,
    };
    let tell = |from, to| Step::Tell { from, to };
    let case = |steps: Vec<Step>, receiver, trimmed, sender, data| Case {
        steps,
        receiver,
        trimmed: Some(trimmed),
        detached: false,
        sender,
        sender_trimmed: None,
        data,
    };
    let beside = vec![write(0), tell(0, 1), one_op, write(0)];
    let below = vec![write(0), tell(0, 1), write(1), write(1), write(0)];
    let good_part = vec![
        write(0),
        tell(0, 1),
        one_op,
        tell(1, 2),
        write(2),
        write(0),
        tell(0, 2),
    ];
    let longer = vec![write(0), write(0), write(0)];
    [
        (
            "an edit beside the first kept one",
            case(beside, (1, 3), 3, 0, Data::Unknown),
        ),
        (
            "an edit below the trim",
            case(below, (1, 4), 4, 0, Data::Unknown),
        ),
        (
            "a good edit and one beside the first kept one",
            case(good_part, (1, 3), 3, 2, Data::Unknown),
        ),
        (
            "the whole history, longer than what it holds",
            case(longer, (0, 2), 2, 0, Data::Since(None)),
        ),
    ]
    .map(|(name, case)| (name.to_string(), case))
    .to_vec()
}

#[test]
fn a_trimmed_doc_takes_all_but_what_builds_on_trimmed_history() {
    let drawn: u64 = std::env::var("TRIM_CASES").map_or(2000, |n| n.parse().unwrap());
    let mut cases = fixed();
    cases.extend((0..drawn).map(|i| (format!("drawn {i}"), draw(&mut StdRng::seed_from_u64(i)))));
    let (mut red, mut seen) = (vec![], BTreeMap::new());
    for (name, case) in &cases {
        let result = catch_unwind(AssertUnwindSafe(|| run(case)))
            .unwrap_or_else(|_| Err("a panic outside the import".to_string()));
        match result {
            Ok(met) if name.starts_with("drawn") => met
                .into_iter()
                .for_each(|m| *seen.entry(m).or_insert(0) += 1),
            Ok(_) => {}
            Err(e) => {
                eprintln!("RED {name}: {e}\n    {case:?}");
                red.push((name, e));
            }
        }
        if red.len() >= 20 {
            break;
        }
    }
    println!("{} cases, {} red, {seen:?}", cases.len(), red.len());
    assert!(red.is_empty(), "red cases: {red:#?}");
    for situation in [
        "accepted",
        "accepted, starts before what it holds",
        "builds exactly on the version below the trim",
        "not trimmed",
        "refused",
        "refused with a good part",
        "waits for missing data",
    ] {
        assert!(seen.contains_key(situation), "never came: {situation}");
    }
}

/// Fixed, because it shows what a caller sees; the random test compares the same with a twin.
#[test]
fn data_of_a_peer_that_trimmed_what_this_doc_lacks_waits_and_the_status_says_so() {
    let peer = LoroDoc::new_auto_commit();
    peer.set_peer_id(1).unwrap();
    write(&peer, 3, 1);
    let receiver = trimmed_copy(&peer, None, 2);
    let before = content(&receiver);
    write(&peer, 3, 1);
    write(&peer, 3, 1);
    let trimmed = trimmed_copy(&peer, Some(&peer.oplog_frontiers()), 3);
    assert_eq!(start(&trimmed).get(&1), Some(&2));

    for mode in [
        ExportMode::updates(&receiver.oplog_vv()),
        ExportMode::Snapshot,
    ] {
        let status = receiver.import(&trimmed.export(mode).unwrap()).unwrap();
        assert!(status.success.is_empty());
        assert_eq!(status.pending.unwrap().get(&1), Some(&(2, 3)));
        assert_eq!(content(&receiver), before);
    }

    let all = peer
        .export(ExportMode::updates(&receiver.oplog_vv()))
        .unwrap();
    assert_eq!(receiver.import(&all).unwrap().pending, None);
    assert_eq!(content(&receiver), content(&peer));
}
