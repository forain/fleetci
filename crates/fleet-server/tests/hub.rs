//! The server core with fake workers over the in-memory transport: no
//! sockets, and an injected clock instead of sleeping through timeouts.

mod common;

use axum::http::StatusCode;
use common::*;
use fleet_proto::*;
use fleet_server::api::MachineDetail;
use fleet_server::hub::{Health, OFFLINE_ALERT_S};
use fleet_server::{Core, Peer};
use std::sync::Arc;

#[tokio::test]
async fn three_workers_register_and_their_snapshots_show_in_the_api() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;

    // Before anyone connects: configured, offline, never seen.
    let before: Vec<MachineView> = get(&core, "/api/v1/machines").await.parse();
    assert_eq!(before.len(), 3);
    assert!(before
        .iter()
        .all(|m| m.state == MachineState::Offline && m.last_seen.is_none() && m.info.is_none()));

    let mut workers = Vec::new();
    for (i, (id, _)) in three().iter().enumerate() {
        let (w, first) = connect(&core, id).await;
        match first {
            ServerMsg::Welcome {
                proto,
                policy,
                scrub,
                acked_seq,
                stop,
            } => {
                assert_eq!(proto, PROTO_VERSION);
                assert_eq!(policy.farm_roots, [format!("/farm/{id}")]);
                assert_eq!(policy.protected_paths, ["/protected"]);
                assert_eq!(scrub.drop_line.len(), 1);
                assert_eq!(acked_seq, 0);
                assert!(stop.is_empty());
            }
            other => panic!("{id}: expected Welcome, got {other:?}"),
        }
        assert!(w.send(WorkerMsg::Heartbeat {
            held: None,
            snapshot: snapshot(id, 10.0 * (i + 1) as f32, vec![])
        }));
        workers.push(w);
    }
    eventually("all snapshots stored", || async {
        core.machines().await.iter().all(|m| m.snapshot.is_some())
    })
    .await;

    let list: Vec<MachineView> = get(&core, "/api/v1/machines").await.parse();
    assert_eq!(
        list.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ["desktop", "mac", "pi1"]
    );
    for (i, m) in list.iter().enumerate() {
        assert_eq!(m.state, MachineState::Online, "{}", m.id);
        assert_eq!(m.last_seen, Some(T0));
        assert_eq!(m.snapshot.as_ref().unwrap().cpu_pct, 10.0 * (i + 1) as f32);
        assert_eq!(m.info.as_ref().unwrap().worker_version, "0.1.0-test");
    }

    let detail: MachineDetail = get(&core, "/api/v1/machines/pi1?since=1h").await.parse();
    assert_eq!(detail.machine.id.as_str(), "pi1");
    assert_eq!(detail.history.len(), 1);
    assert_eq!(detail.history[0].cpu_pct, 30.0);

    let missing = get(&core, "/api/v1/machines/nope").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.parse::<ApiError>().code, "not-found");
    let bad = get(&core, "/api/v1/machines/pi1?since=yesterday").await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
    assert_eq!(bad.parse::<ApiError>().code, "usage");

    let online = events_of(&core, "machine.online").await;
    assert_eq!(online.len(), 3);
    assert!(online
        .iter()
        .all(|e| e.actor.starts_with("worker:") && e.detail["was"] == "offline"));
    assert!(online.windows(2).all(|w| w[0].id < w[1].id));

    let health = get(&core, "/api/v1/health").await;
    assert_eq!(health.status, StatusCode::OK);
    let health: Health = health.parse();
    assert!(health.ok && health.db_ok);
    assert_eq!(
        (
            health.machines_total,
            health.machines_online,
            health.workers_connected
        ),
        (3, 3, 3)
    );
    assert_eq!(health.proto, PROTO_VERSION);
    assert!(health.alerts.is_empty());

    // The Fleet page renders the same machines; the UI is plain HTML.
    let page = get(&core, "/").await;
    assert_eq!(page.status, StatusCode::OK);
    assert!(page.headers["content-type"]
        .to_str()
        .unwrap()
        .starts_with("text/html"));
    assert!(page.headers.contains_key("content-security-policy"));
    for id in ["desktop", "mac", "pi1"] {
        assert!(
            page.text.contains(&format!("id=\"m-{id}\"")),
            "{id} card missing"
        );
    }
    assert!(page.text.contains("3 of 3 machines online"));
    let events_page = get(&core, "/events?type=machine.online").await;
    assert_eq!(events_page.status, StatusCode::OK);
    assert_eq!(
        events_page
            .text
            .matches("<tr><td class=\"num dim\">")
            .count(),
        3
    );

    // A clean close is a disconnect, not yet "offline".
    for w in workers {
        w.close().await;
    }
    assert_eq!(events_of(&core, "machine.disconnected").await.len(), 3);
    assert_eq!(state_of(&core, "mac").await, MachineState::Online);
    assert!(!core.is_connected(&"mac".into()).await);
}

#[tokio::test]
async fn later_phase_routes_do_not_exist() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    for path in ["/api/v1/perf", "/api/v1/device", "/api/v1/nothing"] {
        let r = get(&core, path).await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(r.parse::<ApiError>().code, "not-found", "{path}");
    }
    for path in ["/api/v1/perf", "/api/v1/device"] {
        let r = post(&core, path, "{}").await;
        assert_eq!(r.status, StatusCode::NOT_FOUND, "{path}");
    }
    let r = post(&core, "/api/v1/machines", "").await;
    assert_eq!(r.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(r.parse::<ApiError>().code, "usage");
}

#[tokio::test]
async fn a_repeated_seq_is_acked_again_and_changes_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let pi1: MachineId = "pi1".into();
    let (mut w, _) = connect(&core, "pi1").await;

    let started = |seq| WorkerMsg::TaskStarted {
        seq,
        task: TaskId::new("j-000001.t1"),
        ts: T0,
    };
    for seq in [1, 1, 2, 1] {
        assert!(w.send(started(seq)));
        assert_eq!(w.recv_timeout(WAIT).await, Some(ServerMsg::Ack { seq }));
    }
    assert!(w.send(WorkerMsg::Log {
        seq: 3,
        task: TaskId::new("j-000001.t1"),
        offset: 0,
        data: "line\n".into()
    }));
    assert_eq!(w.recv_timeout(WAIT).await, Some(ServerMsg::Ack { seq: 3 }));
    assert_eq!(core.db().seq_count(&pi1).await.unwrap(), 3);
    assert_eq!(core.db().max_seq(&pi1).await.unwrap(), 3);
    w.close().await;

    // After a reconnect the worker learns what is stored, and resends are still no-ops.
    let running = vec![TaskId::new("j-000001.t1")];
    let hello = WorkerMsg::Hello {
        proto: PROTO_VERSION,
        info: info("pi1"),
        running: running.clone(),
        last_seq: 4,
    };
    let (mut w, first) = connect_as(&core, Peer::Cert { cn: "pi1".into() }, hello).await;
    match first {
        ServerMsg::Welcome {
            acked_seq, stop, ..
        } => {
            assert_eq!(acked_seq, 3);
            // No such task is placed on pi1 (nothing creates tasks in P0): stop it.
            assert_eq!(stop, running);
        }
        other => panic!("expected Welcome, got {other:?}"),
    }
    assert!(w.send(started(2)));
    assert_eq!(w.recv_timeout(WAIT).await, Some(ServerMsg::Ack { seq: 2 }));
    assert!(w.send(started(4)));
    assert_eq!(w.recv_timeout(WAIT).await, Some(ServerMsg::Ack { seq: 4 }));
    assert_eq!(core.db().seq_count(&pi1).await.unwrap(), 4);
    // Another machine's seq space is separate.
    assert_eq!(core.db().seq_count(&"mac".into()).await.unwrap(), 0);
}

#[tokio::test]
async fn a_protocol_mismatch_is_refused_and_shown_as_needs_upgrade() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    for _ in 0..2 {
        let (mut w, first) = connect_as(
            &core,
            Peer::Cert { cn: "mac".into() },
            hello("mac", PROTO_VERSION + 1),
        )
        .await;
        match first {
            ServerMsg::Refused { reason } => {
                assert!(reason.contains("protocol version"), "{reason}")
            }
            other => panic!("expected Refused, got {other:?}"),
        }
        assert_eq!(
            w.recv_timeout(WAIT).await,
            None,
            "the server closes after Refused"
        );
    }
    let view: MachineDetail = get(&core, "/api/v1/machines/mac").await.parse();
    assert_eq!(view.machine.state, MachineState::NeedsUpgrade);
    assert!(view
        .machine
        .state_reason
        .unwrap()
        .contains("incompatible protocol"));
    assert!(get(&core, "/api/v1/machines")
        .await
        .text
        .contains("\"needs-upgrade\""));
    // One event for the episode, not one per retry of the worker's backoff loop.
    assert_eq!(events_of(&core, "machine.needs-upgrade").await.len(), 1);
    assert!(!core.is_connected(&"mac".into()).await);
    let health: Health = get(&core, "/api/v1/health").await.parse();
    assert!(health
        .alerts
        .iter()
        .any(|a| a.text.contains("needs an upgrade")));

    // The upgraded worker is welcome, and the flag is gone.
    let (_w, first) = connect(&core, "mac").await;
    assert!(matches!(first, ServerMsg::Welcome { .. }));
    assert_eq!(state_of(&core, "mac").await, MachineState::Online);
    let online = events_of(&core, "machine.online").await;
    assert_eq!(online.len(), 1);
    assert_eq!(online[0].detail["was"], "needs-upgrade");
}

#[tokio::test]
async fn heartbeat_silence_makes_a_machine_offline_and_later_raises_one_alert() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (mut w, _) = connect(&core, "pi1").await;
    assert!(w.send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("pi1", 5.0, vec![])
    }));
    eventually("snapshot stored", || async {
        core.machine(&"pi1".into())
            .await
            .unwrap()
            .snapshot
            .is_some()
    })
    .await;

    clock.advance(OFFLINE_AFTER_S as i64);
    core.tick().await.unwrap();
    assert_eq!(
        state_of(&core, "pi1").await,
        MachineState::Online,
        "exactly at the limit is not yet offline"
    );
    assert!(events_of(&core, "machine.offline").await.is_empty());

    clock.advance(1);
    core.tick().await.unwrap();
    assert_eq!(state_of(&core, "pi1").await, MachineState::Offline);
    let offline = events_of(&core, "machine.offline").await;
    assert_eq!(offline.len(), 1);
    assert_eq!(offline[0].machine, Some("pi1".into()));
    assert_eq!(offline[0].actor, "server");
    assert_eq!(offline[0].detail["last_seen"], T0);
    // The silent connection is dropped so the worker dials again.
    assert_eq!(w.recv_timeout(WAIT).await, None);
    assert!(!core.is_connected(&"pi1".into()).await);
    // Machines that never connected are not "newly offline".
    core.tick().await.unwrap();
    assert_eq!(events_of(&core, "machine.offline").await.len(), 1);

    // Just short of 30 minutes since the last heartbeat: no alert yet.
    clock.set(T0 + OFFLINE_ALERT_S - 1);
    core.tick().await.unwrap();
    assert!(events_of(&core, "alert.").await.is_empty());
    clock.set(T0 + OFFLINE_ALERT_S);
    core.tick().await.unwrap();
    clock.advance(600);
    core.tick().await.unwrap();
    let alerts = events_of(&core, "alert.machine-offline").await;
    assert_eq!(alerts.len(), 1, "one alert per offline episode");
    assert_eq!(alerts[0].machine, Some("pi1".into()));
    let health: Health = get(&core, "/api/v1/health").await.parse();
    assert!(health
        .alerts
        .iter()
        .any(|a| a.machine.as_deref() == Some("pi1") && a.text.contains("offline for")));
    assert!(get(&core, "/").await.text.contains("class=\"banner\""));

    // It comes back: online again, alert gone.
    let (_w, first) = connect(&core, "pi1").await;
    assert!(matches!(first, ServerMsg::Welcome { .. }));
    assert_eq!(state_of(&core, "pi1").await, MachineState::Online);
    let online = events_of(&core, "machine.online").await;
    assert_eq!(online.len(), 2);
    assert_eq!(online[1].detail["was"], "offline");
    let health: Health = get(&core, "/api/v1/health").await.parse();
    assert!(health.alerts.is_empty());
}

#[tokio::test]
async fn heartbeats_keep_a_machine_online() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (w, _) = connect(&core, "mac").await;
    for i in 1..=12 {
        clock.advance(HEARTBEAT_S as i64 * 6);
        assert!(w.send(WorkerMsg::Heartbeat {
            held: None,
            snapshot: snapshot("mac", i as f32, vec![])
        }));
        let now = core.now();
        eventually("heartbeat seen", || async {
            core.machine(&"mac".into()).await.unwrap().last_seen == Some(now)
        })
        .await;
        core.tick().await.unwrap();
    }
    assert_eq!(state_of(&core, "mac").await, MachineState::Online);
    assert!(events_of(&core, "machine.offline").await.is_empty());
    let detail: MachineDetail = get(&core, "/api/v1/machines/mac?since=5m").await.parse();
    assert_eq!(detail.history.len(), 6, "since= bounds the history");
    assert_eq!(detail.history.last().unwrap().cpu_pct, 12.0);
    // A snapshot that names another machine is ignored.
    assert!(w.send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("pi1", 99.0, vec![])
    }));
    assert!(w.send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("mac", 13.0, vec![])
    }));
    eventually("next snapshot", || async {
        core.machine(&"mac".into())
            .await
            .unwrap()
            .snapshot
            .unwrap()
            .cpu_pct
            == 13.0
    })
    .await;
    assert!(core
        .machine(&"pi1".into())
        .await
        .unwrap()
        .snapshot
        .is_none());
}

#[tokio::test]
async fn health_flags_raise_and_clear_events() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (w, _) = connect(&core, "mac").await;
    let beat = |cpu: f32, flags: Vec<HealthFlag>| WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("mac", cpu, flags),
    };
    let seen = |cpu: f32| {
        let core = core.clone();
        move || {
            let core = core.clone();
            async move {
                core.machine(&"mac".into())
                    .await
                    .unwrap()
                    .snapshot
                    .is_some_and(|s| s.cpu_pct == cpu)
            }
        }
    };

    assert!(w.send(beat(1.0, vec![HealthFlag::Unhealthy, HealthFlag::Thermal])));
    eventually("first", seen(1.0)).await;
    let set = events_of(&core, "machine.flag-set").await;
    assert_eq!(
        set.iter()
            .map(|e| e.detail["flag"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["unhealthy", "thermal"]
    );
    assert_eq!(set[0].detail["note"], "test note");
    assert_eq!(events_of(&core, "alert.machine-unhealthy").await.len(), 1);
    let health: Health = get(&core, "/api/v1/health").await.parse();
    assert_eq!(
        health.alerts.len(),
        1,
        "thermal is shown on the card, not as an alert"
    );
    assert!(health.alerts[0].text.contains("unhealthy"));

    // Unchanged flags: no new events.
    clock.advance(10);
    assert!(w.send(beat(2.0, vec![HealthFlag::Unhealthy, HealthFlag::Thermal])));
    eventually("second", seen(2.0)).await;
    assert_eq!(events_of(&core, "machine.flag").await.len(), 2);

    clock.advance(10);
    assert!(w.send(beat(3.0, vec![HealthFlag::Thermal])));
    eventually("third", seen(3.0)).await;
    let cleared = events_of(&core, "machine.flag-cleared").await;
    assert_eq!(cleared.len(), 1);
    assert_eq!(cleared[0].detail["flag"], "unhealthy");
    assert!(get(&core, "/api/v1/health")
        .await
        .parse::<Health>()
        .alerts
        .is_empty());
}

#[tokio::test]
async fn a_drain_reaches_the_worker_and_survives_a_server_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (mut w, _) = connect(&core, "mac").await;

    let r = post(
        &core,
        "/api/v1/machines/mac/drain",
        r#"{"reason":"disk swap"}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let view: MachineView = r.parse();
    assert_eq!(view.state, MachineState::Draining);
    assert_eq!(view.state_reason.as_deref(), Some("drained: disk swap"));
    assert_eq!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain {
            on: true,
            reason: "disk swap".into()
        })
    );
    let ev = events_of(&core, "machine.drain").await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].actor, "tester", "the token's user is the audit actor");
    assert_eq!(ev[0].detail["reason"], "disk swap");

    // Draining twice is not a second transition.
    let again = post(
        &core,
        "/api/v1/machines/mac/drain",
        r#"{"reason":"disk swap"}"#,
    )
    .await;
    assert_eq!(again.status, StatusCode::OK);
    assert_eq!(events_of(&core, "machine.drain").await.len(), 1);

    // Simulated restart: drop the core, reopen the same database.
    w.close().await;
    core.shutdown().await;
    drop(core);
    clock.advance(30);
    let core = Core::open(config(tmp.path(), &three()), clock.clone())
        .await
        .unwrap();
    let view = core.machine(&"mac".into()).await.unwrap();
    assert_eq!(view.state, MachineState::Draining, "state after restart");
    assert_eq!(view.state_reason.as_deref(), Some("drained: disk swap"));
    assert_eq!(view.info.unwrap().worker_version, "0.1.0-test");
    // The audit log survived too.
    assert_eq!(events_of(&core, "machine.drain").await.len(), 1);

    // The worker reconnects and is told again, right after Welcome.
    let (mut w, first) = connect(&core, "mac").await;
    assert!(matches!(first, ServerMsg::Welcome { .. }));
    assert_eq!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain {
            on: true,
            reason: "disk swap".into()
        })
    );

    let r = post(&core, "/api/v1/machines/mac/undrain", "").await;
    assert_eq!(r.parse::<MachineView>().state, MachineState::Online);
    assert!(matches!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain { on: false, .. })
    ));
    assert_eq!(events_of(&core, "machine.undrain").await.len(), 1);
}

#[tokio::test]
async fn after_a_restart_silence_counts_from_the_start_of_the_new_process() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (w, _) = connect(&core, "pi1").await;
    w.close().await;
    core.shutdown().await;
    drop(core);

    // The server was down for an hour. That is not the machines' fault.
    clock.advance(3600);
    let core = Core::open(config(tmp.path(), &three()), clock.clone())
        .await
        .unwrap();
    core.tick().await.unwrap();
    assert_eq!(state_of(&core, "pi1").await, MachineState::Online);
    clock.advance(OFFLINE_AFTER_S as i64 + 1);
    core.tick().await.unwrap();
    assert_eq!(state_of(&core, "pi1").await, MachineState::Offline);
    assert_eq!(events_of(&core, "machine.offline").await.len(), 1);
}

#[tokio::test]
async fn quarantine_wins_over_drain_and_both_persist() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let (mut w, _) = connect(&core, "pi1").await;
    post(&core, "/api/v1/machines/pi1/drain", "").await;
    assert_eq!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain {
            on: true,
            reason: "drained".into()
        })
    );
    let r = post(
        &core,
        "/api/v1/machines/pi1/quarantine",
        r#"{"reason":"bad sd card"}"#,
    )
    .await;
    let view: MachineView = r.parse();
    assert_eq!(view.state, MachineState::Quarantined);
    assert_eq!(
        view.state_reason.as_deref(),
        Some("quarantined: bad sd card; drained")
    );
    assert!(matches!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain { on: true, .. })
    ));

    // Lifting the quarantine leaves the drain in place: the worker stays drained.
    let r = post(&core, "/api/v1/machines/pi1/unquarantine", "").await;
    assert_eq!(r.parse::<MachineView>().state, MachineState::Draining);
    assert_eq!(
        w.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain {
            on: true,
            reason: "drained".into()
        })
    );
    assert_eq!(events_of(&core, "machine.quarantine").await.len(), 1);
    assert_eq!(events_of(&core, "machine.unquarantine").await.len(), 1);
}

#[tokio::test]
async fn a_wrong_cn_or_an_unknown_machine_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;

    // pi1's certificate, claiming to be mac.
    let (mut w, first) = connect_as(
        &core,
        Peer::Cert { cn: "pi1".into() },
        hello("mac", PROTO_VERSION),
    )
    .await;
    match first {
        ServerMsg::Refused { reason } => assert!(reason.contains("does not match"), "{reason}"),
        other => panic!("expected Refused, got {other:?}"),
    }
    assert_eq!(w.recv_timeout(WAIT).await, None);

    // A valid certificate for a machine that is not in the config.
    let (_w, first) = connect_as(
        &core,
        Peer::Cert { cn: "ghost".into() },
        hello("ghost", PROTO_VERSION),
    )
    .await;
    match first {
        ServerMsg::Refused { reason } => assert!(reason.contains("unknown machine"), "{reason}"),
        other => panic!("expected Refused, got {other:?}"),
    }
    // Insecure mode skips the CN check, not the config check.
    let (_w, first) = connect_as(&core, Peer::Insecure, hello("ghost", PROTO_VERSION)).await;
    assert!(matches!(first, ServerMsg::Refused { .. }));
    let (_w, first) = connect_as(&core, Peer::Insecure, hello("mac", PROTO_VERSION)).await;
    assert!(matches!(first, ServerMsg::Welcome { .. }));

    // Anything but Hello first is refused as well.
    let (_w, first) = connect_as(
        &core,
        Peer::Cert { cn: "pi1".into() },
        WorkerMsg::Bye {
            reason: "confused".into(),
        },
    )
    .await;
    assert!(matches!(first, ServerMsg::Refused { .. }));

    assert_eq!(events_of(&core, "worker.refused").await.len(), 3);
    assert_eq!(state_of(&core, "pi1").await, MachineState::Offline);
    assert!(!core.is_connected(&"pi1".into()).await);
    let list: Vec<MachineView> = get(&core, "/api/v1/machines").await.parse();
    assert_eq!(list.len(), 3, "a refused stranger never becomes a machine");
}

#[tokio::test]
async fn a_newer_connection_supersedes_the_old_one() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let (mut old, _) = connect(&core, "mac").await;
    let (mut new, first) = connect(&core, "mac").await;
    assert!(matches!(first, ServerMsg::Welcome { .. }));
    assert_eq!(
        old.recv_timeout(WAIT).await,
        None,
        "the old connection is closed"
    );
    assert!(core.is_connected(&"mac".into()).await);
    assert_eq!(events_of(&core, "machine.reconnected").await.len(), 1);
    assert!(events_of(&core, "machine.disconnected").await.is_empty());
    post(&core, "/api/v1/machines/mac/drain", "").await;
    assert!(matches!(
        new.recv_timeout(WAIT).await,
        Some(ServerMsg::Drain { on: true, .. })
    ));
}

#[tokio::test]
async fn bye_for_a_device_boot_is_away_not_a_fault() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (mut w, _) = connect(&core, "pi1").await;
    assert!(w.send(WorkerMsg::Bye {
        reason: "device boot: trial".into()
    }));
    assert_eq!(w.recv_timeout(WAIT).await, None);
    assert_eq!(state_of(&core, "pi1").await, MachineState::Away);
    clock.advance(2 * OFFLINE_ALERT_S);
    core.tick().await.unwrap();
    assert!(events_of(&core, "alert.").await.is_empty());
    assert!(events_of(&core, "machine.offline").await.is_empty());
    assert_eq!(events_of(&core, "machine.away").await.len(), 1);

    let (mut w, _) = connect(&core, "pi1").await;
    assert_eq!(state_of(&core, "pi1").await, MachineState::Online);
    // Any other goodbye is an immediate, explained offline.
    assert!(w.send(WorkerMsg::Bye {
        reason: "upgrade".into()
    }));
    assert_eq!(w.recv_timeout(WAIT).await, None);
    assert_eq!(state_of(&core, "pi1").await, MachineState::Offline);
    let off = events_of(&core, "machine.offline").await;
    assert_eq!(off.len(), 1);
    assert_eq!(off[0].detail["reason"], "bye: upgrade");
}

#[tokio::test]
async fn mutating_calls_need_a_token() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    for action in ["drain", "undrain", "quarantine", "unquarantine"] {
        let path = format!("/api/v1/machines/mac/{action}");
        let none = call(&core, "POST", &path, &[], "").await;
        assert_eq!(none.status, StatusCode::UNAUTHORIZED, "{action}");
        assert_eq!(none.parse::<ApiError>().code, "unauthorized");
        assert_eq!(none.headers["www-authenticate"], "Bearer");
        let wrong = call(
            &core,
            "POST",
            &path,
            &[("authorization", "Bearer not-the-token-000000")],
            "",
        )
        .await;
        assert_eq!(wrong.status, StatusCode::UNAUTHORIZED, "{action}");
        let basic = call(
            &core,
            "POST",
            &path,
            &[("authorization", "Basic dGVzdDp0ZXN0")],
            "",
        )
        .await;
        assert_eq!(basic.status, StatusCode::UNAUTHORIZED, "{action}");
    }
    // Nothing happened, and nothing was logged as if it had.
    assert_eq!(state_of(&core, "mac").await, MachineState::Offline);
    assert!(core
        .machine(&"mac".into())
        .await
        .unwrap()
        .state_reason
        .unwrap()
        .contains("never connected"));
    assert!(events_of(&core, "machine.").await.is_empty());

    // With a token: proper errors for a bad target or body.
    let r = post(&core, "/api/v1/machines/ghost/drain", "").await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    assert_eq!(r.parse::<ApiError>().code, "not-found");
    let r = post(&core, "/api/v1/machines/mac/reboot", "").await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    let r = post(&core, "/api/v1/machines/mac/drain", "{not json").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_eq!(r.parse::<ApiError>().code, "usage");
    // Reads stay open.
    assert_eq!(get(&core, "/api/v1/machines").await.status, StatusCode::OK);
    assert_eq!(get(&core, "/api/v1/events").await.status, StatusCode::OK);
}

#[tokio::test]
async fn an_idempotency_key_replays_the_stored_answer() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let auth = bearer();
    let hdr = [
        ("authorization", auth.as_str()),
        ("idempotency-key", "key-1"),
    ];

    let first = call(
        &core,
        "POST",
        "/api/v1/machines/mac/drain",
        &hdr,
        r#"{"reason":"first"}"#,
    )
    .await;
    assert_eq!(first.status, StatusCode::OK);
    assert!(!first.headers.contains_key("idempotency-replayed"));

    // Undrain in between, so a re-execution would be visible.
    post(&core, "/api/v1/machines/mac/undrain", "").await;
    let replay = call(
        &core,
        "POST",
        "/api/v1/machines/mac/drain",
        &hdr,
        r#"{"reason":"different"}"#,
    )
    .await;
    assert_eq!(replay.status, StatusCode::OK);
    assert_eq!(replay.text, first.text, "the stored answer, byte for byte");
    assert_eq!(replay.headers["idempotency-replayed"], "true");
    assert_eq!(
        events_of(&core, "machine.drain").await.len(),
        1,
        "the replay did not drain again"
    );
    assert!(core
        .machine(&"mac".into())
        .await
        .unwrap()
        .state_reason
        .unwrap_or_default()
        .find("drained")
        .is_none());

    // The same key on another call is a conflict, not a silent replay.
    let other = call(&core, "POST", "/api/v1/machines/pi1/drain", &hdr, "").await;
    assert_eq!(other.status, StatusCode::CONFLICT);
    assert_eq!(other.parse::<ApiError>().code, "conflict");

    // Client errors are stored and replayed too.
    let hdr2 = [
        ("authorization", auth.as_str()),
        ("idempotency-key", "key-2"),
    ];
    let a = call(&core, "POST", "/api/v1/machines/ghost/drain", &hdr2, "").await;
    let b = call(&core, "POST", "/api/v1/machines/ghost/drain", &hdr2, "").await;
    assert_eq!(
        (a.status, b.status),
        (StatusCode::NOT_FOUND, StatusCode::NOT_FOUND)
    );
    assert_eq!(b.headers["idempotency-replayed"], "true");

    // A key does not get around authentication.
    let anon = call(
        &core,
        "POST",
        "/api/v1/machines/mac/drain",
        &[("idempotency-key", "key-1")],
        "",
    )
    .await;
    assert_eq!(anon.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn events_can_be_filtered_and_followed() {
    use futures_util::StreamExt;
    let tmp = tempfile::tempdir().unwrap();
    let (core, clock) = open(tmp.path(), &three()).await;
    let (_a, _) = connect(&core, "mac").await;
    clock.advance(7200);
    let (_b, _) = connect(&core, "pi1").await;

    let all: Vec<Event> = get(&core, "/api/v1/events?since=1d").await.parse();
    assert_eq!(all.len(), 2);
    let recent: Vec<Event> = get(&core, "/api/v1/events").await.parse();
    assert_eq!(recent.len(), 1, "the default window is one hour");
    assert_eq!(recent[0].machine, Some("pi1".into()));
    let abs: Vec<Event> = get(&core, &format!("/api/v1/events?since={}", T0))
        .await
        .parse();
    assert_eq!(abs.len(), 2);
    let by_machine: Vec<Event> = get(&core, "/api/v1/events?since=1d&machine=mac")
        .await
        .parse();
    assert_eq!(by_machine.len(), 1);
    let none: Vec<Event> = get(&core, "/api/v1/events?since=1d&type=queue.merged")
        .await
        .parse();
    assert!(none.is_empty());
    let after: Vec<Event> = get(&core, &format!("/api/v1/events?after={}", all[0].id))
        .await
        .parse();
    assert_eq!(after, all[1..]);
    let limited: Vec<Event> = get(&core, "/api/v1/events?since=1d&limit=1").await.parse();
    assert_eq!(limited, all[1..], "a limit keeps the newest");
    assert_eq!(
        get(&core, "/api/v1/events?after=x")
            .await
            .parse::<ApiError>()
            .code,
        "usage"
    );

    // The feed behind GET /events/stream: backlog from a cursor, then live events.
    let feed = fleet_server::api::event_feed(core.clone(), Some(0), Some("machine.".into()))
        .await
        .unwrap();
    let mut feed = Box::pin(feed);
    assert_eq!(feed.next().await.unwrap().id, all[0].id);
    assert_eq!(feed.next().await.unwrap().id, all[1].id);
    post(&core, "/api/v1/machines/mac/drain", "").await;
    let live = tokio::time::timeout(WAIT, feed.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live.kind, "machine.drain");

    // The SSE endpoints answer with an event stream.
    for path in [
        "/api/v1/events/stream",
        "/ui/events/stream",
        "/ui/fleet/stream",
    ] {
        let req = axum::http::Request::get(path)
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = tower::ServiceExt::oneshot(fleet_server::server::app(core.clone()), req)
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(
            resp.headers()["content-type"],
            "text/event-stream",
            "{path}"
        );
    }
}

#[tokio::test]
async fn sse_stream_delivers_backlog_frames() {
    use futures_util::StreamExt;
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let (_a, _) = connect(&core, "mac").await;
    let req = axum::http::Request::get("/api/v1/events/stream?after=0")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = tower::ServiceExt::oneshot(fleet_server::server::app(core.clone()), req)
        .await
        .unwrap();
    let mut body = resp.into_body().into_data_stream();
    let chunk = tokio::time::timeout(WAIT, body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&chunk);
    assert!(
        text.contains("id: 1\n") || text.contains("id:1\n"),
        "{text}"
    );
    let data = text
        .lines()
        .find_map(|l| l.strip_prefix("data:"))
        .expect("a data line");
    let ev: Event = serde_json::from_str(data.trim()).unwrap();
    assert_eq!(ev.kind, "machine.online");

    // The fleet stream starts with a rendered fragment.
    let req = axum::http::Request::get("/ui/fleet/stream")
        .body(axum::body::Body::empty())
        .unwrap();
    let resp = tower::ServiceExt::oneshot(fleet_server::server::app(core.clone()), req)
        .await
        .unwrap();
    let mut body = resp.into_body().into_data_stream();
    let chunk = tokio::time::timeout(WAIT, body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&chunk).contains("id=\"m-mac\""));
}

#[tokio::test]
async fn the_audit_log_cannot_be_rewritten() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let (_w, _) = connect(&core, "mac").await;
    assert_eq!(events_of(&core, "").await.len(), 1);

    // Even a statement that bypasses the server's code is stopped by the schema.
    let url = format!("sqlite://{}", tmp.path().join("fleet.db").display());
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    for sql in ["UPDATE events SET actor = 'nobody'", "DELETE FROM events"] {
        let err = sqlx::query(sql)
            .execute(&pool)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("append-only"), "{sql}: {err}");
    }
    pool.close().await;
    let ev = events_of(&core, "").await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].actor, "worker:mac");
}

#[tokio::test]
async fn the_schema_has_every_table_of_the_data_model() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let tables = core.db().table_names().await.unwrap();
    for want in [
        "machines",
        "snapshots",
        "events",
        "worker_seq",
        "idempotency",
        "jobs",
        "tasks",
        "commands",
        "leases",
        "artifacts",
        "build_keys",
        "queue_entries",
        "queue_state",
        "trains",
        "logs",
    ] {
        assert!(
            tables.iter().any(|t| t == want),
            "table {want} missing from {tables:?}"
        );
    }
}

#[tokio::test]
async fn old_snapshots_are_thinned_to_one_per_minute_and_dropped_after_30_days() {
    use fleet_server::db::{SNAPSHOT_FULL_RES_S, SNAPSHOT_KEEP_S};
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let db = core.db();
    let mac: MachineId = "mac".into();
    let now = T0 - T0 % 60;
    let s = snapshot("mac", 1.0, vec![]);

    // Ten minutes at one per 10 s in each of three ages.
    let fresh = now - 3600;
    let day_old = now - SNAPSHOT_FULL_RES_S - 7200;
    let ancient = now - SNAPSHOT_KEEP_S - 7200;
    for base in [fresh, day_old, ancient] {
        for i in 0..60 {
            db.insert_snapshot(base + i * 10, &s).await.unwrap();
        }
    }
    db.insert_snapshot(day_old, &snapshot("pi1", 1.0, vec![]))
        .await
        .unwrap();
    assert_eq!(db.snapshot_count(&mac).await.unwrap(), 180);

    let cut = db.downsample_snapshots(now, 0).await.unwrap();
    assert_eq!(cut, now - SNAPSHOT_FULL_RES_S);
    assert_eq!(
        db.snapshots_since(&mac, fresh, 1000).await.unwrap().len(),
        60,
        "the last 24 h keep full resolution"
    );
    assert_eq!(
        db.snapshot_count(&mac).await.unwrap(),
        60 + 10,
        "older: one per minute; past 30 days: gone"
    );
    assert_eq!(
        db.snapshot_count(&"pi1".into()).await.unwrap(),
        1,
        "machines are thinned independently"
    );
    // Running it again, from the previous cut, changes nothing.
    assert_eq!(db.downsample_snapshots(now, cut).await.unwrap(), cut);
    assert_eq!(db.snapshot_count(&mac).await.unwrap(), 70);
}

#[tokio::test]
async fn insecure_workers_are_refused_off_loopback() {
    use fleet_server::net::{serve_workers, WorkerSecurity};
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    // 192.0.2.0/24 is the documentation range: the check fires before any bind.
    let err = serve_workers(
        core.clone(),
        "192.0.2.1:7443".parse().unwrap(),
        WorkerSecurity::InsecureLoopback,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("loopback"), "{err}");
    let err = serve_workers(
        core.clone(),
        "0.0.0.0:0".parse().unwrap(),
        WorkerSecurity::InsecureLoopback,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("loopback"), "{err}");
    let _core: Arc<Core> = core;
}
