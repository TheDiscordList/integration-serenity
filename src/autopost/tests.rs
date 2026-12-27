use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::time::SystemTime;

use serde_json::json;
use serenity::all::{ApplicationId, HttpBuilder};

use super::*;

#[path = "../../tests/support/mod.rs"]
mod support;

use support::{MockServer, Reply};

const APP_ID: u64 = 161_660_517_914_509_312;

const COMMANDS_JSON: &str = r#"[
  {"id":"1","application_id":"161660517914509312","version":"1","type":1,"name":"config",
   "description":"Configure the bot","default_member_permissions":"32","dm_permission":true,
   "nsfw":false,"integration_types":[0],"contexts":null,
   "options":[{"type":2,"name":"logging","description":"Logging","options":[
     {"type":1,"name":"set","description":"Set the channel","options":[
       {"type":3,"name":"level","description":"Level","required":true,
        "choices":[{"name":"High","value":"high"},{"name":"Low","value":"low"}]},
       {"type":4,"name":"days","description":"Days","choices":[{"name":"Week","value":7}]}
     ]}
   ]}]},
  {"id":"2","application_id":"161660517914509312","version":"1","type":3,"name":"Report message",
   "description":"","default_member_permissions":null,"nsfw":false}
]"#;

type Events = Arc<Mutex<Vec<Event>>>;

fn builder(server: &MockServer, events: &Events) -> AutoposterBuilder {
    let events = Arc::clone(events);
    let mut builder = Autoposter::builder("tdl_test_token")
        .base_url(&server.url)
        .on_event(move |event| events.lock().unwrap().push(event.clone()));
    builder.config.retry_base = Duration::from_millis(5);
    builder
}

fn handles(server: &MockServer) -> Handles {
    Handles {
        cache: Arc::new(Cache::new()),
        http: Arc::new(
            HttpBuilder::new("discord-token")
                .proxy(&server.url)
                .ratelimiter_disabled(true)
                .application_id(ApplicationId::new(APP_ID))
                .build(),
        ),
    }
}

/// READY for one shard, without starting the background loops.
fn ready(poster: &Autoposter, server: &MockServer, shard_id: u32, total_shards: u32) {
    poster
        .inner
        .record_ready(handles(server), APP_ID, shard_id, total_shards);
}

fn taken(events: &Events) -> Vec<Event> {
    std::mem::take(&mut *events.lock().unwrap())
}

fn throttled() -> PostResult {
    PostResult {
        ok: false,
        status: Some(429),
        skipped: Some(Skip::Throttled),
    }
}

#[tokio::test]
async fn stats_request_carries_headers_and_body() {
    let server = MockServer::ok().await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    let result = poster.post_stats().await;

    assert_eq!(
        result,
        PostResult {
            ok: true,
            status: Some(200),
            skipped: None
        }
    );
    let posts = server.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].path, format!("/bots/{APP_ID}/stats"));
    assert_eq!(
        posts[0].header("authorization"),
        Some("Bearer tdl_test_token")
    );
    assert_eq!(posts[0].header("content-type"), Some("application/json"));
    assert_eq!(posts[0].header("user-agent"), Some(crate::http::USER_AGENT));
    assert_eq!(
        posts[0].body_text(),
        r#"{"server_count":0,"shard_count":1}"#
    );
    assert_eq!(
        taken(&events),
        [Event::Posted {
            publisher: Publisher::Stats,
            status: 200
        }]
    );
}

#[tokio::test]
async fn a_panicking_event_callback_is_contained() {
    let server = MockServer::ok().await;
    let poster = Autoposter::builder("tdl_test_token")
        .base_url(&server.url)
        .on_event(|_| panic!("boom"))
        .build();
    ready(&poster, &server, 0, 1);

    assert!(poster.post_stats().await.ok);
}

#[tokio::test]
async fn a_bearer_prefix_on_the_token_is_not_doubled() {
    let server = MockServer::ok().await;
    let poster = Autoposter::builder(" Bearer abc ")
        .base_url(format!("{}/", server.url))
        .build();
    ready(&poster, &server, 0, 1);

    poster.post_stats().await;

    let post = &server.posts()[0];
    assert_eq!(post.header("authorization"), Some("Bearer abc"));
    assert_eq!(post.path, format!("/bots/{APP_ID}/stats"));
}

#[tokio::test]
async fn heartbeat_reports_every_local_shard_and_omits_what_is_unknown() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 2);
    poster.inner.on_stage(1, ConnectionStage::Identifying);

    assert!(poster.post_heartbeat().await.ok);

    let post = &server.posts()[0];
    assert_eq!(post.path, format!("/bots/{APP_ID}/heartbeat"));
    assert_eq!(
        post.json(),
        json!({
            "cluster": 0,
            "cluster_count": 1,
            "shards": [
                {"id": 0, "status": "ready", "guilds": 0},
                {"id": 1, "status": "connecting"}
            ]
        })
    );
}

#[tokio::test]
async fn heartbeat_cadence_follows_the_server_grace_window() {
    for (seconds, expected) in [(90, 30), (600, 60), (3, 15)] {
        let server = MockServer::start(move |_| {
            Reply::new(200, format!(r#"{{"next_beat_within_seconds":{seconds}}}"#))
        })
        .await;
        let poster = builder(&server, &Events::default()).build();
        ready(&poster, &server, 0, 1);

        poster.post_heartbeat().await;

        assert_eq!(
            poster.inner.state().heartbeat_interval,
            Duration::from_secs(expected)
        );
    }
}

#[tokio::test]
async fn out_of_band_beats_keep_ten_seconds_from_the_last_beat() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    let before = Instant::now();
    assert!(poster.post_heartbeat().await.ok);
    let next = poster.inner.out_of_band_beat().unwrap();
    assert!(next >= before + Duration::from_secs(10), "{next:?}");

    poster.inner.state().last_beat_at = Instant::now().checked_sub(Duration::from_secs(20));
    let next = poster.inner.out_of_band_beat().unwrap();
    assert!(next <= Instant::now() + Duration::from_secs(1), "{next:?}");
}

#[tokio::test]
async fn a_burst_of_stage_changes_cannot_postpone_the_beat() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default())
        .stats(false)
        .commands(false)
        .build();
    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);
    server.wait_for_posts(1, Duration::from_secs(5)).await;
    poster.inner.state().last_beat_at = Instant::now().checked_sub(Duration::from_secs(20));

    for _ in 0..8 {
        poster.inner.on_stage(0, ConnectionStage::Connected);
        sleep(Duration::from_millis(250)).await;
    }

    assert_eq!(server.posts().len(), 2);
}

#[tokio::test]
async fn a_cluster_override_is_reported_verbatim() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).cluster(2, 4).build();
    ready(&poster, &server, 8, 16);

    assert!(poster.post_heartbeat().await.ok);

    let body = server.posts()[0].json();
    assert_eq!(body["cluster"], 2);
    assert_eq!(body["cluster_count"], 4);
    assert_eq!(
        body["shards"],
        json!([{"id": 8, "status": "ready", "guilds": 0}])
    );
}

#[tokio::test]
async fn an_invalid_cluster_override_is_ignored() {
    for (id, count) in [(4, 4), (0, 0), (0, 1025)] {
        let poster = Autoposter::builder("token").cluster(id, count).build();
        assert_eq!(poster.inner.config.cluster, None);
    }
}

#[tokio::test]
async fn an_unknown_cluster_count_sends_no_heartbeat() {
    let server = MockServer::ok().await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    // Shard 1 of 2 runs in some other process this one cannot see.
    ready(&poster, &server, 0, 2);

    assert_eq!(
        poster.post_heartbeat().await,
        PostResult::skip(Skip::ClusterCountUnknown)
    );
    assert_eq!(
        poster.post_stats().await,
        PostResult::skip(Skip::Unmeasurable)
    );
    assert!(taken(&events).is_empty());

    // Once every shard has had time to boot, the loop disables itself.
    poster.inner.state().ready_at = Instant::now().checked_sub(Duration::from_secs(120));
    assert_eq!(poster.inner.heartbeat_tick().await, None);

    assert!(server.requests().is_empty());
    assert_eq!(
        taken(&events),
        [Event::Disabled {
            publisher: Publisher::Heartbeat,
            status: None,
            reason: "cluster-count-unknown"
        }]
    );
}

#[test]
fn a_restarting_shard_stays_in_the_report_and_the_cluster_count_stays_known() {
    let runner = |id| LocalShard {
        id,
        status: ShardStatus::Ready,
        latency: None,
    };
    let mut seen = BTreeMap::new();
    with_restarting_shards(&mut seen, vec![runner(0), runner(1)]);

    let shards = with_restarting_shards(&mut seen, vec![runner(1)]);

    assert_eq!(
        shards
            .iter()
            .map(|shard| (shard.id, shard.status))
            .collect::<Vec<_>>(),
        [(0, ShardStatus::Connecting), (1, ShardStatus::Ready)]
    );
    let poster = Autoposter::new("token");
    assert_eq!(poster.inner.cluster(Some(2), &shards), Some((0, 1)));

    assert!(with_restarting_shards(&mut seen, Vec::new()).is_empty());
}

#[tokio::test]
async fn unauthorized_disables_every_publisher() {
    let server = MockServer::start(|_| Reply::new(401, r#"{"message":"Unauthenticated."}"#)).await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_stats().await, PostResult::failed(Some(401)));

    for publisher in [Publisher::Stats, Publisher::Heartbeat, Publisher::Commands] {
        assert!(poster.inner.is_disabled(publisher), "{publisher}");
    }
    let disabled = PostResult::skip(Skip::Disabled);
    assert_eq!(poster.inner.publish_stats(false).await, disabled);
    assert_eq!(poster.inner.beat(false).await, disabled);
    assert_eq!(poster.inner.publish_commands(false).await, disabled);
    assert_eq!(server.requests().len(), 1);
    assert_eq!(
        taken(&events),
        [Event::Disabled {
            publisher: Publisher::Stats,
            status: Some(401),
            reason: "unauthorized"
        }]
    );

    // A manual post re-arms its own publisher.
    assert_eq!(poster.post_heartbeat().await.status, Some(401));
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn plan_403_suspends_heartbeats_without_disabling_them() {
    let server = MockServer::start(|_| Reply::new(403, "{}")).await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(
        poster.post_heartbeat().await,
        PostResult {
            ok: false,
            status: Some(403),
            skipped: Some(Skip::Plan)
        }
    );
    assert!(!poster.inner.is_disabled(Publisher::Heartbeat));
    let until = poster.inner.state().gates[Publisher::Heartbeat as usize]
        .suspended_until
        .unwrap();
    assert!(until >= Instant::now() + Duration::from_secs(29 * 60));

    let next = poster.inner.heartbeat_tick().await.unwrap();
    assert!(next >= until, "the next beat must wait out the suspension");

    let events = taken(&events);
    assert_eq!(events.len(), 1, "a plan error is reported once: {events:?}");
    assert!(matches!(
        events[0],
        Event::Error {
            publisher: Publisher::Heartbeat,
            status: Some(403),
            retryable: false,
            ..
        }
    ));
}

#[tokio::test]
async fn a_manual_beat_that_gets_past_a_403_wakes_the_heartbeat_loop() {
    let answers = AtomicUsize::new(0);
    let server = MockServer::start(move |_| match answers.fetch_add(1, Ordering::SeqCst) {
        0 => Reply::new(403, "{}"),
        _ => Reply::new(200, "{}"),
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);
    poster.inner.heartbeat_tick().await;

    assert!(poster.post_heartbeat().await.ok);

    let woken = poster.inner.heartbeat_wake.notified();
    assert!(timeout(Duration::from_secs(1), woken).await.is_ok());
    let next = poster.inner.out_of_band_beat().unwrap();
    assert!(next <= Instant::now() + Duration::from_secs(35));
}

#[tokio::test]
async fn not_found_disables_only_that_publisher() {
    let server = MockServer::start(|request| {
        Reply::new(
            if request.path.ends_with("/stats") {
                404
            } else {
                200
            },
            "{}",
        )
    })
    .await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_stats().await, PostResult::failed(Some(404)));

    assert!(poster.inner.is_disabled(Publisher::Stats));
    assert!(!poster.inner.is_disabled(Publisher::Heartbeat));
    assert!(poster.post_heartbeat().await.ok);
    let event = taken(&events).remove(0);
    assert_eq!(
        event,
        Event::Disabled {
            publisher: Publisher::Stats,
            status: Some(404),
            reason: "not-found"
        }
    );
    let message = event.to_string();
    assert!(
        message.contains("server listing") && !message.contains("token"),
        "{message}"
    );
}

#[tokio::test]
async fn conflict_disables_the_commands_publisher() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" => Reply::new(200, COMMANDS_JSON),
        _ => Reply::new(409, "{}"),
    })
    .await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_commands().await, PostResult::failed(Some(409)));

    assert!(poster.inner.is_disabled(Publisher::Commands));
    assert_eq!(
        taken(&events),
        [Event::Disabled {
            publisher: Publisher::Commands,
            status: Some(409),
            reason: "conflict"
        }]
    );
}

#[tokio::test]
async fn throttling_suspends_stats_and_commands_but_not_heartbeats() {
    let server = MockServer::start(|request| {
        if request.path.ends_with("/stats") {
            Reply::new(429, "{}").header("retry-after", "120")
        } else if request.method == "GET" {
            Reply::new(200, COMMANDS_JSON)
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_stats().await, throttled());

    let until = poster
        .inner
        .api
        .as_ref()
        .unwrap()
        .suspended_until()
        .unwrap();
    assert!(until >= Instant::now() + Duration::from_secs(119));
    assert!(until <= Instant::now() + Duration::from_secs(123));
    assert_eq!(
        poster.post_commands().await,
        PostResult::skip(Skip::Suspended)
    );
    assert!(poster.post_heartbeat().await.ok);

    let paths: Vec<String> = server.posts().into_iter().map(|post| post.path).collect();
    assert_eq!(
        paths,
        [
            format!("/bots/{APP_ID}/stats"),
            format!("/bots/{APP_ID}/heartbeat")
        ]
    );
}

#[tokio::test]
async fn a_scheduled_post_retries_a_rate_limit_once_the_window_lifts() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = MockServer::start(move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            Reply::new(429, "{}").header("retry-after", "1")
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert!(poster.inner.publish_stats(false).await.ok);
    assert_eq!(server.posts().len(), 2);
}

#[tokio::test]
async fn a_rate_limit_past_the_next_run_is_left_to_that_run() {
    let server = MockServer::start(|_| Reply::new(429, "{}").header("retry-after", "120")).await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    let result = tokio::time::timeout(Duration::from_secs(5), poster.inner.beat(false))
        .await
        .expect("the retry waited past the next run");

    assert_eq!(result, throttled());
    assert_eq!(server.posts().len(), 1);
}

#[tokio::test]
async fn a_throttled_heartbeat_leaves_stats_and_commands_alone() {
    let server = MockServer::start(|request| {
        if request.path.ends_with("/heartbeat") {
            Reply::new(429, "{}").header("retry-after", "120")
        } else if request.method == "GET" {
            Reply::new(200, COMMANDS_JSON)
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_heartbeat().await, throttled());

    assert_eq!(poster.inner.api.as_ref().unwrap().suspended_until(), None);
    assert!(poster.post_stats().await.ok);
    assert!(poster.post_commands().await.ok);
}

#[tokio::test]
async fn throttling_reads_the_rate_limit_reset_header_only_without_a_retry_after() {
    let reset = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 600;
    for (retry_after, seconds) in [("", 598..=602), ("120", 118..=122)] {
        let server = MockServer::start(move |_| {
            Reply::new(429, "{}")
                .header("retry-after", retry_after)
                .header("x-ratelimit-reset", reset.to_string())
        })
        .await;
        let poster = builder(&server, &Events::default()).build();
        ready(&poster, &server, 0, 1);

        assert_eq!(poster.post_stats().await, throttled());

        let api = poster.inner.api.as_ref().unwrap();
        let wait = api.suspended_until().unwrap() - Instant::now();
        assert!(seconds.contains(&wait.as_secs()), "{retry_after}: {wait:?}");
    }
}

#[tokio::test]
async fn server_errors_are_retried() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = MockServer::start(move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) < 2 {
            Reply::new(503, "")
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert!(poster.post_stats().await.ok);
    assert_eq!(server.posts().len(), 3);
}

#[tokio::test]
async fn a_redirect_is_not_followed() {
    let server = MockServer::start(|_| Reply::new(302, "").header("location", "/landing")).await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_stats().await, PostResult::failed(Some(302)));
    assert!(server
        .requests()
        .iter()
        .all(|request| request.path != "/landing"));
}

#[tokio::test]
async fn persistent_server_errors_stop_after_three_attempts() {
    let server = MockServer::start(|_| Reply::new(500, "")).await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_heartbeat().await, PostResult::failed(Some(500)));

    assert_eq!(server.posts().len(), 3);
    assert!(!poster.inner.is_disabled(Publisher::Heartbeat));
    assert!(matches!(
        taken(&events)[..],
        [Event::Error {
            publisher: Publisher::Heartbeat,
            status: Some(500),
            retryable: true,
            ..
        }]
    ));
}

#[tokio::test]
async fn retries_never_run_past_the_next_tick() {
    let server = MockServer::start(|_| Reply::new(503, "")).await;
    let mut builder = builder(&server, &Events::default());
    // A first backoff of 30-60 s cannot fit before the next 30 s heartbeat.
    builder.config.retry_base = Duration::from_secs(60);
    let poster = builder.build();
    ready(&poster, &server, 0, 1);

    let result = tokio::time::timeout(Duration::from_secs(5), poster.post_heartbeat())
        .await
        .expect("the retry waited past the next tick");

    assert_eq!(result, PostResult::failed(Some(503)));
    assert_eq!(server.posts().len(), 1);
}

#[tokio::test]
async fn client_errors_other_than_408_and_425_are_not_retried() {
    for (status, attempts) in [(413, 1), (408, 3), (425, 3)] {
        let server = MockServer::start(move |_| Reply::new(status, "{}")).await;
        let poster = builder(&server, &Events::default()).build();
        ready(&poster, &server, 0, 1);

        assert_eq!(poster.post_heartbeat().await.status, Some(status));
        assert_eq!(server.posts().len(), attempts, "{status}");
    }
}

#[tokio::test]
async fn payload_errors_are_reported_once_and_keep_the_publisher() {
    let server = MockServer::start(|_| Reply::new(422, r#"{"message":"invalid"}"#)).await;
    let events = Events::default();
    let poster = builder(&server, &events).build();
    ready(&poster, &server, 0, 1);

    assert_eq!(poster.post_heartbeat().await, PostResult::failed(Some(422)));
    assert_eq!(poster.post_heartbeat().await, PostResult::failed(Some(422)));

    assert_eq!(server.posts().len(), 2);
    assert!(!poster.inner.is_disabled(Publisher::Heartbeat));
    assert_eq!(taken(&events).len(), 1);
}

#[tokio::test]
async fn commands_are_forwarded_with_only_the_fields_the_api_accepts() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" => Reply::new(200, COMMANDS_JSON),
        _ => Reply::new(200, "{}"),
    })
    .await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    assert!(poster.post_commands().await.ok);

    let requests = server.requests();
    assert_eq!(requests[0].method, "GET");
    assert_eq!(
        requests[0].path,
        format!("/api/v10/applications/{APP_ID}/commands")
    );
    let post = &requests[1];
    assert_eq!(post.path, format!("/bots/{APP_ID}/commands"));
    assert!(!post.body_text().contains("null"), "{}", post.body_text());
    assert_eq!(
        post.json(),
        json!({"commands": [
            {
                "type": 1, "name": "config", "description": "Configure the bot", "nsfw": false,
                "default_member_permissions": "32",
                "options": [{"type": 2, "name": "logging", "description": "Logging", "options": [
                    {"type": 1, "name": "set", "description": "Set the channel", "options": [
                        {"type": 3, "name": "level", "description": "Level", "required": true,
                         "choices": [{"name": "High", "value": "high"}, {"name": "Low", "value": "low"}]},
                        {"type": 4, "name": "days", "description": "Days",
                         "choices": [{"name": "Week", "value": 7}]}
                    ]}
                ]}]
            },
            {"type": 3, "name": "Report message", "nsfw": false}
        ]})
    );
}

#[tokio::test]
async fn an_empty_command_list_is_only_posted_on_request() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" => Reply::new(200, "[]"),
        _ => Reply::new(200, "{}"),
    })
    .await;

    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);
    assert_eq!(poster.post_commands().await, PostResult::skip(Skip::Empty));
    assert!(server.posts().is_empty());

    let poster = builder(&server, &Events::default())
        .post_empty_commands(true)
        .build();
    ready(&poster, &server, 0, 1);
    assert!(poster.post_commands().await.ok);
    assert_eq!(server.posts()[0].body_text(), r#"{"commands":[]}"#);
}

#[test]
fn the_stats_interval_has_a_floor() {
    let builder = Autoposter::builder("t").stats_interval(Duration::ZERO);
    assert_eq!(builder.config.stats_interval, STATS_MIN_GAP);
}

#[tokio::test]
async fn stats_respect_the_minimum_gap_and_skip_unchanged_counts() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);
    assert!(poster.post_stats().await.ok);
    assert_eq!(poster.post_stats().await, PostResult::skip(Skip::MinGap));

    let count = Arc::new(AtomicU64::new(7));
    let source = Arc::clone(&count);
    let mut gapless = builder(&server, &Events::default())
        .server_count(move || std::future::ready(Some(source.load(Ordering::SeqCst))));
    gapless.config.stats_min_gap = Duration::ZERO;
    let poster = gapless.build();
    ready(&poster, &server, 0, 1);

    assert!(poster.post_stats().await.ok);
    assert_eq!(poster.post_stats().await, PostResult::skip(Skip::Unchanged));
    count.store(8, Ordering::SeqCst);
    assert!(poster.post_stats().await.ok);
    assert_eq!(server.posts().len(), 3);
}

#[tokio::test]
async fn stats_wait_for_every_local_shard_to_be_ready() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 2);
    poster.inner.on_stage(1, ConnectionStage::Identifying);

    assert_eq!(
        poster.post_stats().await,
        PostResult::skip(Skip::Unmeasurable)
    );
    assert!(server.posts().is_empty());

    poster.inner.on_stage(1, ConnectionStage::Connected);

    assert!(poster.post_stats().await.ok);
}

#[tokio::test]
async fn a_server_count_that_panics_or_hangs_is_unmeasurable() {
    let server = MockServer::ok().await;
    let calls = AtomicUsize::new(0);
    let mut builder = builder(&server, &Events::default()).server_count(move || {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        async move {
            match call {
                0 => panic!("redis down"),
                1 => std::future::pending().await,
                _ => Some(7),
            }
        }
    });
    builder.config.measure_timeout = Duration::from_millis(20);
    let poster = builder.build();
    ready(&poster, &server, 0, 1);

    for _ in 0..2 {
        let result = timeout(Duration::from_secs(5), poster.post_stats()).await;
        assert_eq!(result, Ok(PostResult::skip(Skip::Unmeasurable)));
    }
    assert!(poster.post_stats().await.ok);
}

#[tokio::test]
async fn only_cluster_zero_publishes_stats() {
    let server = MockServer::ok().await;

    let other = builder(&server, &Events::default())
        .cluster(1, 2)
        .server_count(|| async { Some(10) })
        .build();
    ready(&other, &server, 2, 4);
    assert_eq!(other.post_stats().await, PostResult::skip(Skip::NotElected));

    let unsummed = builder(&server, &Events::default()).cluster(0, 2).build();
    ready(&unsummed, &server, 0, 4);
    assert_eq!(
        unsummed.post_stats().await,
        PostResult::skip(Skip::Unmeasurable)
    );

    let summed = builder(&server, &Events::default())
        .cluster(0, 2)
        .server_count(|| async { Some(1234) })
        .build();
    ready(&summed, &server, 0, 4);
    assert!(summed.post_stats().await.ok);

    let posts = server.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0].body_text(),
        r#"{"server_count":1234,"shard_count":4}"#
    );
}

#[tokio::test]
async fn ready_starts_all_three_publishers_and_stop_ends_them() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" => Reply::new(200, COMMANDS_JSON),
        _ => Reply::new(200, "{}"),
    })
    .await;
    let mut builder = builder(&server, &Events::default());
    builder.config.stats_first_delay = Duration::from_millis(20);
    builder.config.commands_delay = Duration::from_millis(40);
    let poster = builder.build();

    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);

    let posts = server.wait_for_posts(3, Duration::from_secs(5)).await;
    let mut kinds: Vec<&str> = posts
        .iter()
        .map(|post| post.path.rsplit('/').next().unwrap())
        .collect();
    kinds.sort_unstable();
    assert_eq!(kinds, ["commands", "heartbeat", "stats"]);

    poster.stop();
    assert!(lock(&poster.inner.tasks).is_empty());
    // A second READY after stop() starts nothing.
    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);
    assert!(lock(&poster.inner.tasks).is_empty());
}

fn commands_only(server: &MockServer) -> Autoposter {
    let mut builder = builder(server, &Events::default())
        .stats(false)
        .heartbeat(false);
    builder.config.commands_delay = Duration::ZERO;
    builder.config.commands_retry = Duration::from_millis(20);
    builder.build()
}

#[tokio::test]
async fn commands_come_back_after_a_server_error_until_they_land() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = MockServer::start(move |request| {
        if request.method == "GET" {
            Reply::new(200, COMMANDS_JSON)
        } else if counter.fetch_add(1, Ordering::SeqCst) < 3 {
            Reply::new(503, "{}")
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let poster = commands_only(&server);

    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);

    server.wait_for_posts(4, Duration::from_secs(5)).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(server.posts().len(), 4);
}

#[tokio::test]
async fn commands_come_back_after_a_failed_fetch_from_discord() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = MockServer::start(move |request| {
        if request.method != "GET" {
            Reply::new(200, "{}")
        } else if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            Reply::new(500, "{}")
        } else {
            Reply::new(200, COMMANDS_JSON)
        }
    })
    .await;
    let poster = commands_only(&server);

    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);

    server.wait_for_posts(1, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn commands_come_back_after_the_suspension_dropped_them() {
    let server = MockServer::start(|request| match request.method.as_str() {
        "GET" => Reply::new(200, COMMANDS_JSON),
        _ => Reply::new(200, "{}"),
    })
    .await;
    let poster = commands_only(&server);
    *lock(poster.inner.api.as_ref().unwrap().suspended_until_mut()) =
        Some(Instant::now() + Duration::from_millis(50));

    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);

    server.wait_for_posts(1, Duration::from_secs(5)).await;
}

#[tokio::test]
async fn a_terminal_client_error_ends_the_command_retries() {
    for status in [422, 404, 401] {
        let server = MockServer::start(move |request| match request.method.as_str() {
            "GET" => Reply::new(200, COMMANDS_JSON),
            _ => Reply::new(status, "{}"),
        })
        .await;
        let poster = commands_only(&server);

        poster.inner.on_ready(handles(&server), APP_ID, 0, 1);

        server.wait_for_posts(1, Duration::from_secs(5)).await;
        sleep(Duration::from_millis(100)).await;
        assert_eq!(server.posts().len(), 1, "{status}");
    }
}

#[tokio::test]
async fn a_manual_post_that_lands_ends_the_command_retries() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let server = MockServer::start(move |request| {
        if request.method == "GET" {
            Reply::new(200, COMMANDS_JSON)
        } else if counter.fetch_add(1, Ordering::SeqCst) < 3 {
            Reply::new(503, "{}")
        } else {
            Reply::new(200, "{}")
        }
    })
    .await;
    let mut builder = builder(&server, &Events::default())
        .stats(false)
        .heartbeat(false);
    builder.config.commands_delay = Duration::ZERO;
    builder.config.commands_retry = Duration::from_millis(500);
    let poster = builder.build();

    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);
    // All three attempts fail, which leaves the 500 ms retry pending.
    server.wait_for_posts(3, Duration::from_secs(5)).await;

    assert!(poster.post_commands().await.ok);
    sleep(Duration::from_millis(800)).await;
    assert_eq!(server.posts().len(), 4);
}

#[test]
fn only_an_answer_that_cannot_change_settles_the_commands_post() {
    let ok = PostResult {
        ok: true,
        status: Some(200),
        skipped: None,
    };
    assert!(commands_settled(&ok));
    assert!(commands_settled(&PostResult::failed(Some(422))));
    assert!(commands_settled(&PostResult::skip(Skip::Empty)));
    assert!(commands_settled(&PostResult::skip(Skip::Disabled)));

    assert!(!commands_settled(&PostResult::failed(Some(503))));
    assert!(!commands_settled(&PostResult::failed(Some(408))));
    assert!(!commands_settled(&PostResult::failed(None)));
    assert!(!commands_settled(&throttled()));
    assert!(!commands_settled(&PostResult::skip(Skip::Suspended)));
    assert!(!commands_settled(&PostResult::skip(Skip::Plan)));
    assert!(!commands_settled(&PostResult::skip(Skip::FetchFailed)));
}

#[tokio::test]
async fn dropping_the_last_handle_ends_the_background_tasks() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);
    server.wait_for_posts(1, Duration::from_secs(5)).await;

    let weak = Arc::downgrade(&poster.inner);
    drop(poster);

    let deadline = Instant::now() + Duration::from_secs(5);
    while weak.upgrade().is_some() {
        assert!(
            Instant::now() < deadline,
            "the tasks kept the autoposter alive"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_guild_change_that_comes_due_during_a_manual_post_is_not_left_to_the_interval() {
    let server = MockServer::ok().await;
    let poster = builder(&server, &Events::default()).build();
    ready(&poster, &server, 0, 1);

    let manual = poster.inner.stats_busy.lock().await;
    let due = poster.inner.publish_stats(false).await;
    drop(manual);

    assert_eq!(due, PostResult::skip(Skip::InFlight));
    let next = poster.inner.next_stats_run(&due).unwrap();
    assert!(next <= Instant::now() + STATS_REMEASURE);
}

#[tokio::test]
async fn guild_changes_debounce_into_one_stats_post() {
    let server = MockServer::ok().await;
    let count = Arc::new(AtomicU64::new(1));
    let source = Arc::clone(&count);
    let mut builder = builder(&server, &Events::default())
        .heartbeat(false)
        .commands(false)
        .server_count(move || std::future::ready(Some(source.load(Ordering::SeqCst))));
    builder.config.stats_first_delay = Duration::from_millis(10);
    builder.config.stats_debounce = Duration::from_millis(30);
    builder.config.stats_min_gap = Duration::from_millis(200);
    let poster = builder.build();
    poster.inner.on_ready(handles(&server), APP_ID, 0, 1);
    server.wait_for_posts(1, Duration::from_secs(5)).await;

    count.store(4, Ordering::SeqCst);
    for _ in 0..3 {
        poster.inner.stats_wake.notify_one();
    }

    let posts = server.wait_for_posts(2, Duration::from_secs(5)).await;
    assert_eq!(posts[1].json()["server_count"], 4);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(server.posts().len(), 2);
}

/// Every SDK runs the same fixture, so a shared default cannot drift in one of them. The
/// signature vectors are in `tests/webhooks.rs`: that feature builds without this module.
#[test]
fn defaults_match_the_shared_fixture() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/sdk-conformance.json")).unwrap();
    let seconds = |value: &Value| Duration::from_secs(value.as_u64().unwrap());
    let defaults = &fixture["defaults"];
    let config = Config::default();

    assert_eq!(defaults["base_url"], DEFAULT_BASE_URL);
    assert_eq!(seconds(&defaults["timeout_seconds"]), crate::http::TIMEOUT);
    assert_eq!(
        seconds(&defaults["forbidden_reprobe_seconds"]),
        PLAN_REPROBE
    );

    let retry = &defaults["retry"];
    assert_eq!(retry["attempts"], MAX_ATTEMPTS);
    assert_eq!(seconds(&retry["backoff_base_seconds"]), config.retry_base);
    assert_eq!(
        seconds(&retry["backoff_max_seconds"]),
        config.retry_base * crate::http::BACKOFF_MAX_FACTOR
    );

    let rate_limit = &defaults["rate_limit"];
    assert_eq!(
        seconds(&rate_limit["default_seconds"]),
        crate::http::DEFAULT_RETRY_AFTER
    );
    assert_eq!(rate_limit["max_seconds"], crate::http::MAX_SUSPENSION_SECS);
    assert_eq!(
        seconds(&rate_limit["jitter_max_seconds"]),
        crate::http::RETRY_JITTER
    );

    let stats = &defaults["stats"];
    assert_eq!(
        seconds(&stats["first_delay_seconds"]),
        config.stats_first_delay
    );
    assert_eq!(seconds(&stats["interval_seconds"]), config.stats_interval);
    assert_eq!(seconds(&stats["debounce_seconds"]), config.stats_debounce);
    assert_eq!(seconds(&stats["min_gap_seconds"]), config.stats_min_gap);
    assert_eq!(seconds(&stats["force_after_seconds"]), STATS_FORCE_AFTER);

    let heartbeat = &defaults["heartbeat"];
    assert_eq!(
        seconds(&heartbeat["interval_seconds"]),
        config.heartbeat_interval
    );
    assert_eq!(seconds(&heartbeat["jitter_max_seconds"]), HEARTBEAT_JITTER);

    let commands = &defaults["commands"];
    assert_eq!(
        seconds(&commands["first_delay_seconds"]),
        config.commands_delay
    );
    assert_eq!(seconds(&commands["retry_seconds"]), config.commands_retry);

    // serenity has no terminal stage, so "disconnected" is the one state this crate never sends.
    let states: Vec<Value> = [
        ShardStatus::Ready,
        ShardStatus::Connecting,
        ShardStatus::Resuming,
    ]
    .iter()
    .map(|status| serde_json::to_value(status).unwrap())
    .chain([json!("disconnected")])
    .collect();
    assert_eq!(fixture["shard_states"], Value::Array(states));
}

#[test]
fn connection_stages_map_to_api_statuses() {
    let cases = [
        (ConnectionStage::Connected, "ready"),
        (ConnectionStage::Connecting, "connecting"),
        (ConnectionStage::Handshake, "connecting"),
        (ConnectionStage::Identifying, "connecting"),
        (ConnectionStage::Resuming, "resuming"),
        (ConnectionStage::Disconnected, "connecting"),
    ];
    for (stage, status) in cases {
        assert_eq!(
            serde_json::to_value(ShardStatus::from(stage)).unwrap(),
            status
        );
    }
}
