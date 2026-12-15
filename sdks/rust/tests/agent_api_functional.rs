//! The Agent API client against a fake agent on a real Unix socket, and on a loopback TCP
//! listener with an app token: negotiation, errors, idempotency, streams, history, whispers,
//! events, inbox consumers, capabilities, timeouts, the app-token transport, and the Room
//! platform (room streams over an HTTP upgrade, RPC, shared state, envelope v2, provenance).

#![cfg(unix)]

#[allow(dead_code)]
#[path = "../tools/agent-api-codegen/src/codegen.rs"]
mod codegen;
#[path = "agent_api/fake_agent.rs"]
mod fake_agent;
#[path = "agent_api/spec.rs"]
mod spec;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use beam_network_sdk::agent_api::{
    is_unverified_content, message_provenance, models, AgentApiError, BeamLocalAgentClient,
    BeamLocalAgentClientOptions, EventInboxQuery, EventStreamQuery, HistoryQuery, IncomingQuery,
    ListenQuery, Mentions, Message, Since, WhisperListenQuery,
};
use fake_agent::{status, Answer, FakeAgent, Request, CHANNEL, MEMBER, ROOM, TOKEN};
use futures_util::StreamExt;
use serde_json::{json, Value};
use spec::full;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn client(agent: &FakeAgent, timeout: Option<Duration>) -> BeamLocalAgentClient {
    BeamLocalAgentClient::with_options(BeamLocalAgentClientOptions {
        socket_path: Some(agent.socket_path.clone()),
        timeout: timeout.or(Some(Duration::from_secs(120))),
        ..Default::default()
    })
    .unwrap()
}

fn token_client(agent: &FakeAgent) -> BeamLocalAgentClient {
    BeamLocalAgentClient::with_app_token(format!("http://127.0.0.1:{}", agent.port), TOKEN).unwrap()
}

const PUBLISHER: &str = r#"{"member_id": "btr_member_grace", "display_name": "Grace", "kind": "agent", "role_ids": [], "is_room_owner": false}"#;

/// A delivered message of `schema` with every field set, carrying `text`.
fn delivery(publication_id: &str, text: &str, schema: &str, extra: Value) -> Value {
    let mut value = full(
        schema,
        json!({
            "publication_id": publication_id,
            "publisher_member_id": "btr_member_grace",
            "publisher_sequence": 1,
            "content_type": "text/plain",
            "payload": base64::engine::general_purpose::STANDARD.encode(text),
            "text": text,
            "relay_id": "r1",
            "plan_version": 1,
            "received_at": "2026-12-12T09:30:00.123Z",
            "publisher": serde_json::from_str::<Value>(PUBLISHER).unwrap(),
            "mentions": [MEMBER],
            "mentions_me": true,
        }),
    );
    if let (Value::Object(object), Value::Object(extra)) = (&mut value, extra) {
        object.extend(extra);
    }
    value
}

fn error_body(code: &str, message: &str) -> Value {
    json!({"error": {"code": code, "message": message}})
}

#[tokio::test]
async fn beam_client_names_the_application_and_a_bad_name_is_refused() {
    let agent = FakeAgent::start(|_, answer| async move { Some(answer) }).await;
    let named = BeamLocalAgentClient::with_options(BeamLocalAgentClientOptions {
        socket_path: Some(agent.socket_path.clone()),
        client_name: Some("acme-notes/1.4.2".to_string()),
        ..Default::default()
    })
    .unwrap();
    named.get_status().await.unwrap();
    let request = &agent.requests()[0];
    assert_eq!(request.header("beam-client"), Some("acme-notes/1.4.2"));
    assert_eq!(request.header("beam-local-api-min"), Some("14"));
    assert_eq!(request.header("beam-local-api-max"), Some("14"));
    assert_eq!(request.header("beam-cli-version"), None);
    assert_eq!(request.header("host"), Some("beam-agent"));
    for bad in ["no version", "a/b/c", "-x/1", "x/"] {
        let refused = BeamLocalAgentClient::with_options(BeamLocalAgentClientOptions {
            socket_path: Some(agent.socket_path.clone()),
            client_name: Some(bad.to_string()),
            ..Default::default()
        });
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn an_error_keeps_the_code_retryability_details_and_retry_after() {
    let later = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(30));
    let agent = FakeAgent::start(move |request, mut answer| {
        let later = later.clone();
        async move {
            if request.path.ends_with("/publish") {
                let body = json!({"error": {"code": "channel_rekeying", "message": "re-keying", "retryable": true, "details": {"phase": "rekeying"}}});
                answer.reply_with(503, body, &[("retry-after", "7")]).await;
            } else if request.path.ends_with(&format!("/whispers/{MEMBER}")) {
                let body = json!({"error": {"code": "message_idempotency_conflict", "message": "other", "retryable": false}});
                answer.reply(409, body).await;
            } else if request.path == format!("/v1/rooms/{ROOM}") {
                answer
                    .reply_with(503, error_body("daemon_stopping", "stopping"), &[("retry-after", &later)])
                    .await;
            } else if request.path.ends_with("/keep") {
                let body = json!({"error": {"code": "app_token_scope_denied", "message": "no", "details": {"required_scope": "rooms:write"}}});
                answer.reply(403, body).await;
            } else {
                return Some(answer);
            }
            None
        }
    })
    .await;
    let client = client(&agent, None);
    let error = client
        .publish(ROOM, CHANNEL, "hi")
        .idempotency_key("pub-1")
        .await
        .unwrap_err();
    assert!(matches!(error, AgentApiError::Unavailable(_)), "{error:?}");
    assert_eq!(error.code(), Some("channel_rekeying"));
    assert!(error.retryable());
    assert_eq!(error.retry_after(), Some(Duration::from_secs(7)));
    assert_eq!(
        error.details().unwrap().details.get("phase"),
        Some(&json!("rekeying"))
    );
    assert_eq!(
        error.idempotency_key(),
        Some("pub-1"),
        "the key to send the same change again"
    );
    assert_eq!(error.status(), Some(503));

    let conflict = client.whisper(ROOM, MEMBER, "psst").await.unwrap_err();
    assert!(
        matches!(conflict, AgentApiError::Conflict(_)),
        "{conflict:?}"
    );
    assert!(!conflict.retryable());
    assert!(
        conflict.idempotency_key().is_some(),
        "a whisper carries a fresh key"
    );

    let stopping = client.get_room(ROOM).await.unwrap_err();
    assert!(
        matches!(stopping, AgentApiError::Unavailable(_)),
        "{stopping:?}"
    );
    let wait = stopping.retry_after().unwrap();
    assert!(
        (Duration::from_secs(28)..=Duration::from_secs(31)).contains(&wait),
        "{wait:?}"
    );
    assert_eq!(stopping.idempotency_key(), None, "a read carries no key");

    let denied = client.get_room_keep(ROOM).await.unwrap_err();
    assert!(
        matches!(denied, AgentApiError::PermissionDenied(_)),
        "{denied:?}"
    );
    assert_eq!(denied.required_scope(), Some("rooms:write"));
}

#[tokio::test]
async fn a_wait_beyond_what_a_duration_holds_is_no_retry_after() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == format!("/v1/rooms/{ROOM}") {
            let body = error_body("daemon_stopping", "stopping");
            answer
                .reply_with(503, body, &[("retry-after", "99999999999999999999")])
                .await;
        } else {
            let body = json!({"error": {"code": "resource_exhausted", "message": "slow", "details": {"retry_after_seconds": 1e20}}});
            answer.reply(429, body).await;
        }
        None
    })
    .await;
    let client = client(&agent, None);
    let stopping = client.get_room(ROOM).await.unwrap_err();
    assert!(
        matches!(stopping, AgentApiError::Unavailable(_)),
        "{stopping:?}"
    );
    assert_eq!(
        (stopping.code(), stopping.retry_after()),
        (Some("daemon_stopping"), None)
    );
    let slow = client.request("GET", "/v1/network").await.unwrap_err();
    assert!(matches!(slow, AgentApiError::RateLimit(_)), "{slow:?}");
    assert_eq!(slow.retry_after(), None);
    assert!(slow.retryable());
}

#[tokio::test]
async fn each_error_follows_its_code_then_its_status() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        let (status, body): (u16, Value) = match request.path.as_str() {
            "/v1/a" => (400, error_body("insufficient_credits", "top up")),
            "/v1/b" => (409, error_body("room_not_found", "gone")),
            "/v1/c" => (422, json!({"error": {"message": "bad"}})),
            "/v1/d" => (410, error_body("expired", "late")),
            "/v1/e" => (429, json!({"error": {"code": "resource_exhausted", "message": "slow", "details": {"retry_after_seconds": 2}}})),
            "/v1/f" => (426, error_body("other", "update")),
            "/v1/g" => (500, error_body("internal", "boom")),
            "/v1/h" => (502, json!({})),
            "/v1/i" => (418, json!({})),
            "/v1/j" => (401, error_body("app_token_invalid", "who")),
            _ => (501, error_body("btr_capability_unavailable", "off")),
        };
        answer.reply(status, body).await;
        None
    })
    .await;
    let client = client(&agent, None);
    type Expected = fn(&AgentApiError) -> bool;
    let kinds: Vec<(&str, Expected)> = vec![
        ("/v1/a", |error| {
            matches!(error, AgentApiError::InsufficientCredits(_))
        }),
        ("/v1/b", |error| matches!(error, AgentApiError::NotFound(_))),
        ("/v1/c", |error| {
            matches!(error, AgentApiError::BadRequest(_))
        }),
        ("/v1/d", |error| matches!(error, AgentApiError::Expired(_))),
        ("/v1/e", |error| {
            matches!(error, AgentApiError::RateLimit(_))
                && error.retry_after() == Some(Duration::from_secs(2))
                && error.retryable()
        }),
        ("/v1/f", |error| {
            matches!(error, AgentApiError::Unsupported(_))
        }),
        ("/v1/g", |error| matches!(error, AgentApiError::Server(_))),
        ("/v1/h", |error| {
            matches!(error, AgentApiError::Server(_)) && error.code().is_none()
        }),
        ("/v1/i", |error| {
            matches!(error, AgentApiError::Api(_)) && error.to_string().contains("HTTP 418")
        }),
        ("/v1/j", |error| {
            matches!(error, AgentApiError::Authentication(_))
        }),
        ("/v1/k", |error| {
            matches!(error, AgentApiError::Unsupported(_))
        }),
    ];
    for (path, expected) in kinds {
        let error = client.request("GET", path).await.unwrap_err();
        assert!(expected(&error), "{path}: {error:?}");
    }
}

#[tokio::test]
async fn a_change_carries_the_callers_key_or_a_fresh_one() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer
            .reply(
                200,
                full("WhisperResult", json!({"publication_id": "btr_pub_w"})),
            )
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    client
        .whisper(ROOM, MEMBER, "psst")
        .idempotency_key("whisper-1")
        .await
        .unwrap();
    client.whisper(ROOM, MEMBER, vec![1u8, 2, 3]).await.unwrap();
    let requests = agent.requests();
    assert_eq!(requests[0].header("idempotency-key"), Some("whisper-1"));
    let fresh = requests[1].header("idempotency-key").unwrap();
    assert!(
        fresh.len() == 36
            && fresh
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-'),
        "{fresh}"
    );
    assert_eq!(
        requests[0].body,
        Some(json!({"text": "psst", "content_type": "text/plain"}))
    );
    assert_eq!(
        requests[1].body,
        Some(json!({"payload_base64": "AQID", "content_type": "application/octet-stream"}))
    );
    let long = "k".repeat(256);
    for key in [long.as_str(), "has space", ""] {
        let refused = client.whisper(ROOM, MEMBER, "x").idempotency_key(key).await;
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{key}"
        );
    }
    assert!(matches!(
        client.whisper(ROOM, MEMBER, "").await,
        Err(AgentApiError::InvalidArgument(_))
    ));
    let large = client.publish(ROOM, CHANNEL, vec![0u8; 900 * 1024]).await;
    assert!(
        matches!(large, Err(AgentApiError::InvalidArgument(_))),
        "{large:?}"
    );
    let keyless = client.get_room(ROOM).idempotency_key("k-1").await;
    assert!(
        matches!(keyless, Err(AgentApiError::InvalidArgument(_))),
        "a read takes no key"
    );
    assert_eq!(agent.requests().len(), 2, "refused locally, nothing sent");
}

#[tokio::test]
async fn history_pages_follow_next_since() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        let body = if request.query.contains("since=btr_pub_2") {
            full(
                "HistoryResponse",
                json!({"messages": [delivery("btr_pub_3", "three", "HistoryMessageDelivery", json!({}))], "has_more": false}),
            )
        } else {
            full(
                "HistoryResponse",
                json!({
                    "messages": [
                        delivery("btr_pub_1", "one", "HistoryMessageDelivery", json!({})),
                        delivery("btr_pub_2", "two", "HistoryMessageDelivery", json!({})),
                    ],
                    "has_more": true,
                    "next_since": "btr_pub_2",
                }),
            )
        };
        answer.reply(200, body).await;
        None
    })
    .await;
    let client = client(&agent, None);
    let page = client
        .history(
            ROOM,
            CHANNEL,
            &HistoryQuery {
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.messages[0].data().unwrap(), b"one");
    assert_eq!(
        page.messages[0]
            .publisher
            .as_ref()
            .and_then(|publisher| publisher.display_name.clone()),
        Some("Grace".to_string())
    );
    let seen: Vec<String> = client
        .history_pages(ROOM, CHANNEL, None, None)
        .map(|message| message.unwrap().publication_id)
        .collect()
        .await;
    assert_eq!(seen, ["btr_pub_1", "btr_pub_2", "btr_pub_3"]);
    assert_eq!(agent.requests()[0].query, "limit=2");
    let refused = client
        .history(
            ROOM,
            CHANNEL,
            &HistoryQuery {
                limit: Some(0),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(refused, Err(AgentApiError::InvalidArgument(_))));
}

#[tokio::test]
async fn a_since_time_outside_the_years_1_to_9999_is_refused_before_anything_is_sent() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer
            .reply(200, json!({"messages": [], "has_more": false}))
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let far = Duration::from_secs(400_000_000_000);
    for time in [
        SystemTime::UNIX_EPOCH + far,
        SystemTime::UNIX_EPOCH.checked_sub(far).unwrap(),
    ] {
        let refused = client
            .history(
                ROOM,
                CHANNEL,
                &HistoryQuery {
                    since: Some(Since::Time(time)),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{refused:?}"
        );
    }
    assert!(agent.requests().is_empty(), "refused locally, nothing sent");
}

#[tokio::test]
async fn a_listen_exposes_its_headers_and_the_agent_ending_it_is_not_an_error() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        let lines = [
            delivery(
                "btr_pub_1",
                "kept",
                "MessageDelivery",
                json!({"transport": "local-history"}),
            ),
            delivery("btr_pub_2", "live", "MessageDelivery", json!({})),
        ];
        answer
            .ndjson(
                &lines,
                &[
                    ("beam-listen-retained", "true"),
                    ("beam-listen-history", "true"),
                ],
            )
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let query = ListenQuery {
        history: Some(true),
        since: Some("btr_pub_0".into()),
        ..Default::default()
    };
    let mut stream = client.listen(ROOM, CHANNEL, &query).await.unwrap();
    assert!(stream.ready() && stream.retained() && stream.history());
    let mut texts = Vec::new();
    while let Some(message) = stream.next().await {
        texts.push(String::from_utf8(message.unwrap().data().unwrap()).unwrap());
    }
    assert_eq!(texts, ["kept", "live"]);
    assert!(stream.ended_by_agent());
    let request = &agent.requests()[0];
    assert_eq!(request.query, "history=true&since=btr_pub_0");
    assert_eq!(
        request.header("accept"),
        Some("application/x-ndjson, application/json")
    );
}

#[tokio::test]
async fn listen_whispers_yields_each_whisper_with_its_sender() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        let line = delivery(
            "btr_pub_w",
            "psst",
            "WhisperMessage",
            json!({"member_id": "btr_member_grace"}),
        );
        answer.ndjson(&[line], &[]).await;
        None
    })
    .await;
    let client = client(&agent, None);
    let stream = client
        .listen_whispers(ROOM, &WhisperListenQuery::default())
        .await
        .unwrap();
    let whispers: Vec<(String, Vec<u8>)> = stream
        .map(|whisper| {
            let whisper = whisper.unwrap();
            (whisper.member_id.clone(), whisper.data().unwrap())
        })
        .collect()
        .await;
    assert_eq!(
        whispers,
        [("btr_member_grace".to_string(), b"psst".to_vec())]
    );
}

#[tokio::test]
async fn stream_events_ends_with_where_to_resume() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/status" {
            return Some(answer);
        }
        let message = delivery("btr_pub_1", "hi", "MessageDelivery", json!({}));
        let lines = [
            full("Event", json!({"type": "message", "event_id": "e1", "room_id": ROOM, "message": message})),
            json!({"type": "stream.ended", "at": "2026-12-12T09:30:01Z", "reason": "lagging", "resume_since": "e1"}),
        ];
        answer.ndjson(&lines, &[]).await;
        None
    })
    .await;
    let client = client(&agent, None);
    let query = EventStreamQuery {
        mentions: Some(Mentions::Me),
        ..Default::default()
    };
    let mut stream = client.stream_events(&query).await.unwrap();
    let event = stream.next().await.unwrap().unwrap();
    assert_eq!(event.event_id.as_deref(), Some("e1"));
    assert_eq!(event.message.as_ref().unwrap().data().unwrap(), b"hi");
    let ended = stream.next().await.unwrap().unwrap_err();
    assert!(
        matches!(ended, AgentApiError::StreamEnded { .. }),
        "{ended:?}"
    );
    assert_eq!(
        (ended.code(), ended.resume_since()),
        (Some("lagging"), Some("e1"))
    );
    assert!(ended.retryable());
    assert!(
        stream.next().await.is_none(),
        "the stream ends with its error"
    );
    assert_eq!(agent.requests().last().unwrap().query, "mentions=me");
}

#[tokio::test]
async fn an_inbox_read_long_polls_past_the_client_timeout_and_acks() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/status" {
            return Some(answer);
        }
        if request.path == "/v1/inbox" {
            tokio::time::sleep(Duration::from_millis(400)).await;
            answer
                .reply(
                    200,
                    full("EventInboxBatch", json!({"events": null, "next_ack": "e9"})),
                )
                .await;
        } else {
            answer.reply(200, full("EventInboxAck", json!({}))).await;
        }
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(200)));
    let query = EventInboxQuery {
        wait: Some(Duration::from_secs(1)),
        ..Default::default()
    };
    let batch = client.read_event_inbox("triage", &query).await.unwrap();
    assert_eq!(
        (batch.events.len(), batch.next_ack.as_deref()),
        (0, Some("e9"))
    );
    client
        .ack_event_inbox("triage", &"e9".into())
        .await
        .unwrap();
    let requests = agent.requests();
    assert_eq!(
        requests.last().unwrap().body,
        Some(json!({"event_id": "e9"}))
    );
    assert!(
        requests[1].query.contains("wait=1s"),
        "{}",
        requests[1].query
    );
    let sent = requests.len();
    for (consumer, limit) in [("", None), (" ", None), ("a/b", None), ("triage", Some(0))] {
        let query = EventInboxQuery {
            limit,
            ..Default::default()
        };
        let refused = client.read_event_inbox(consumer, &query).await;
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{consumer:?} {limit:?}"
        );
    }
    let refused = client
        .read_event_inbox(
            "triage",
            &EventInboxQuery {
                wait: Some(Duration::from_secs(86_401)),
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(refused, Err(AgentApiError::InvalidArgument(_))));
    assert_eq!(agent.requests().len(), sent);
}

#[tokio::test]
async fn an_experimental_operation_is_refused_and_the_status_read_again_when_missing() {
    let served = Arc::new(Mutex::new(vec!["btr.rooms"]));
    let shared = served.clone();
    let agent = FakeAgent::start(move |request, mut answer| {
        let served = shared.clone();
        async move {
            if request.path == "/v1/status" {
                let capabilities = served.lock().unwrap().clone();
                answer.reply(200, status(&capabilities)).await;
            } else {
                answer
                    .reply(200, full("RoomKeepStatus", json!({"room_id": ROOM})))
                    .await;
            }
            None
        }
    })
    .await;
    let client = client(&agent, None);
    let missing = client.get_room_keep(ROOM).await.unwrap_err();
    match &missing {
        AgentApiError::CapabilityUnavailable {
            capability,
            operation,
        } => {
            assert_eq!(
                (capability.as_str(), operation.as_str()),
                ("btr.room.keep", "get_room_keep")
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(missing.code(), Some("capability_unavailable"));
    served.lock().unwrap().push("btr.room.keep");
    client.get_room_keep(ROOM).await.unwrap();
    let paths: Vec<String> = agent
        .requests()
        .into_iter()
        .map(|request| request.path)
        .collect();
    assert_eq!(
        paths,
        [
            "/v1/status",
            "/v1/status",
            &format!("/v1/rooms/{ROOM}/keep")
        ]
    );
    assert!(client.has_capability("btr.room.keep").await.unwrap());
    assert_eq!(
        client.capabilities(false).await.unwrap(),
        ["btr.room.keep", "btr.rooms"]
    );
}

#[tokio::test]
async fn a_503_makes_the_client_read_the_capabilities_again() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let agent = FakeAgent::start(move |request, mut answer| {
        let calls = counter.clone();
        async move {
            if request.path == "/v1/status" {
                return Some(answer);
            }
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                answer
                    .reply(200, full("RoomKeepStatus", json!({"room_id": ROOM})))
                    .await;
            } else {
                answer
                    .reply(503, error_body("btr_capability_unavailable", "no"))
                    .await;
            }
            None
        }
    })
    .await;
    let client = client(&agent, None);
    client.get_room_keep(ROOM).await.unwrap();
    for _ in 0..2 {
        let error = client.get_room_keep(ROOM).await.unwrap_err();
        assert!(matches!(error, AgentApiError::Unsupported(_)), "{error:?}");
    }
    let reads = agent
        .requests()
        .iter()
        .filter(|request| request.path == "/v1/status")
        .count();
    assert_eq!(
        reads, 2,
        "read for the first call, then again after the first 503"
    );
}

#[tokio::test]
async fn an_app_token_reaches_the_loopback_listener_and_never_shows() {
    let mut agent = FakeAgent::start_tcp(|request, mut answer| async move {
        if request.path == "/v1/status" {
            answer
                .reply(403, error_body("app_token_scope_denied", "status:read"))
                .await;
        } else {
            answer
                .reply(200, full("RoomKeepStatus", json!({"room_id": ROOM})))
                .await;
        }
        None
    })
    .await;
    let client = token_client(&agent);
    client.get_room_keep(ROOM).await.unwrap();
    let request = agent.requests().last().unwrap().clone();
    assert_eq!(
        request.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(
        request.header("host"),
        Some(format!("127.0.0.1:{}", agent.port).as_str())
    );
    assert!(!format!("{client:?}").contains(TOKEN));
    assert_eq!(
        client.url(),
        Some(format!("http://127.0.0.1:{}", agent.port).as_str())
    );
    client.get_room_keep(ROOM).await.unwrap();
    let reads = agent
        .requests()
        .iter()
        .filter(|request| request.path == "/v1/status")
        .count();
    assert_eq!(reads, 1, "an unreadable status is not read again");
    agent.stop();
    let down = client.get_room(ROOM).await.unwrap_err();
    assert!(
        matches!(down, AgentApiError::LocalAgentUnavailable { .. }),
        "{down:?}"
    );
    assert!(!down.to_string().contains(TOKEN));
}

#[tokio::test]
async fn has_capability_does_not_guess_when_an_app_token_cannot_read_the_status() {
    let agent = FakeAgent::start_tcp(|_, mut answer| async move {
        answer
            .reply(403, error_body("app_token_scope_denied", "status:read"))
            .await;
        None
    })
    .await;
    let client = token_client(&agent);
    let denied = client.has_capability("made.up").await.unwrap_err();
    assert!(
        matches!(denied, AgentApiError::PermissionDenied(_)),
        "{denied:?}"
    );
}

#[tokio::test]
async fn a_token_client_on_localhost_reaches_the_loopback_listener() {
    let agent = FakeAgent::start_tcp(|_, answer| async move { Some(answer) }).await;
    let client =
        BeamLocalAgentClient::with_app_token(format!("http://localhost:{}", agent.port), TOKEN)
            .unwrap();
    client.get_status().await.unwrap();
    assert_eq!(
        agent.requests()[0].header("host"),
        Some(format!("localhost:{}", agent.port).as_str())
    );
}

#[test]
fn the_app_listener_must_be_plain_http_on_a_loopback_host() {
    for url in [
        "https://127.0.0.1:8640",
        "http://10.0.0.5:8640",
        "http://agent.example:8640",
        "http://user:pass@127.0.0.1:8640",
        "http://127.0.0.1:8640/v1",
        "http://127.0.0.1:8640?x=1",
        "http://127.0.0.1]:8640",
        "http://]localhost[:8640",
        "http://[localhost]:8640",
        "http://[127.0.0.1]:8640",
    ] {
        let refused = BeamLocalAgentClient::with_app_token(url, TOKEN);
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{url}"
        );
    }
    for url in [
        "http://127.0.0.1:8640",
        "http://[::1]:8640",
        "http://localhost:8640",
        "http://127.1.2.3:8640/",
    ] {
        BeamLocalAgentClient::with_app_token(url, TOKEN).unwrap();
    }
    for token in ["", "has space", "tab\there"] {
        assert!(
            BeamLocalAgentClient::with_app_token("http://127.0.0.1:8640", token).is_err(),
            "{token:?}"
        );
    }
}

#[test]
fn options_that_cannot_go_together_are_refused() {
    let refused = [
        BeamLocalAgentClientOptions {
            url: Some("http://127.0.0.1:8640".to_string()),
            ..Default::default()
        },
        BeamLocalAgentClientOptions {
            app_token: Some(TOKEN.to_string()),
            ..Default::default()
        },
        BeamLocalAgentClientOptions {
            socket_path: Some("/tmp/agent.sock".into()),
            url: Some("http://127.0.0.1:8640".to_string()),
            app_token: Some(TOKEN.to_string()),
            ..Default::default()
        },
        BeamLocalAgentClientOptions {
            timeout: Some(Duration::ZERO),
            ..Default::default()
        },
    ];
    for options in refused {
        let described = format!("{options:?}");
        assert!(
            !described.contains(TOKEN),
            "the options never show the token"
        );
        assert!(
            matches!(
                BeamLocalAgentClient::with_options(options),
                Err(AgentApiError::InvalidArgument(_))
            ),
            "{described}"
        );
    }
}

#[tokio::test]
async fn read_inbox_object_streams_the_bytes_of_a_range() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        let first = if request.header("range") == Some("bytes=0-3") {
            1
        } else {
            0
        };
        answer
            .raw(
                206,
                &[first, 2, 3, 4],
                &[
                    ("content-type", "application/octet-stream"),
                    ("content-range", "bytes 0-3/10"),
                ],
            )
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let download = client
        .read_inbox_object(ROOM, "btr_transfer_1", Some("bytes=0-3"))
        .await
        .unwrap();
    assert_eq!(download.status(), 206);
    assert_eq!(download.header("content-range"), Some("bytes 0-3/10"));
    assert_eq!(download.bytes().await.unwrap(), [1, 2, 3, 4]);
}

#[tokio::test]
async fn request_calls_any_route_and_names_the_key_of_a_failed_change() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/custom" {
            answer.cut();
        } else {
            answer.reply(200, json!({"network": "ok"})).await;
        }
        None
    })
    .await;
    let client = client(&agent, None);
    let answer = client
        .request("GET", "/v1/network")
        .query("verbose", true)
        .await
        .unwrap();
    assert_eq!(answer, json!({"network": "ok"}));
    assert_eq!(agent.requests()[0].target, "/v1/network?verbose=true");
    let keyed = client
        .request("POST", "/v1/custom")
        .idempotency_key("raw-1")
        .await
        .unwrap_err();
    assert_eq!(
        (keyed.idempotency_key(), keyed.retryable()),
        (Some("raw-1"), true)
    );
    let unkeyed = client.request("POST", "/v1/custom").await.unwrap_err();
    assert!(!unkeyed.retryable());
    for path in ["v1/network", "/v1/network?x=1", "//evil.example/v1/network"] {
        let refused = client.request("GET", path).await;
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{path}"
        );
    }
    assert!(matches!(
        client.request("TRACE", "/v1/network").await,
        Err(AgentApiError::InvalidArgument(_))
    ));
}

#[tokio::test]
async fn connect_with_invitation_enrolls_under_a_key() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer.reply(200, json!({"room_id": ROOM})).await;
        None
    })
    .await;
    let client = client(&agent, None);
    let answer = client
        .connect_with_invitation("https://coordinator.example", ROOM, "inv-1", Some(60))
        .await
        .unwrap();
    assert_eq!(answer, json!({"room_id": ROOM}));
    let request = &agent.requests()[0];
    assert_eq!(
        (request.method.as_str(), request.path.as_str()),
        ("POST", "/v1/agent-connection/room-invitation")
    );
    assert!(
        request.header("idempotency-key").is_some(),
        "a fresh key unless the call names one"
    );
    assert_eq!(
        request.body,
        Some(
            json!({"coordinator_url": "https://coordinator.example", "room_id": ROOM, "invitation_token": "inv-1", "lease_ttl_seconds": 60})
        )
    );
}

#[tokio::test]
async fn a_broken_connection_is_retryable_under_a_key_and_not_for_a_change_without_one() {
    let agent = FakeAgent::start(|request, answer| async move {
        if request.path == "/v1/status" {
            return Some(answer);
        }
        answer.cut();
        None
    })
    .await;
    let client = client(&agent, None);
    let keyed = client
        .publish(ROOM, CHANNEL, "hi")
        .idempotency_key("pub-2")
        .await
        .unwrap_err();
    assert!(matches!(keyed, AgentApiError::Unavailable(_)), "{keyed:?}");
    assert_eq!(
        (keyed.retryable(), keyed.idempotency_key(), keyed.status()),
        (true, Some("pub-2"), Some(0))
    );
    let read = client.get_room(ROOM).await.unwrap_err();
    assert!(read.retryable());
    let refresh = client.refresh_room(ROOM).await.unwrap_err();
    assert!(!refresh.retryable());
    assert!(
        refresh.to_string().contains("no idempotency key"),
        "{refresh}"
    );
    let kept = client.keep_room(ROOM).await.unwrap_err();
    assert!(kept.retryable(), "a PUT may be sent again");
    let object: models::PublishObjectRequest = serde_json::from_value(
        json!({"file": "/tmp/report.pdf", "ttl_seconds": 600, "idempotency_key": "obj-1"}),
    )
    .unwrap();
    let published = client
        .publish_object(ROOM, CHANNEL, &object)
        .await
        .unwrap_err();
    assert_eq!(
        (published.retryable(), published.idempotency_key()),
        (true, Some("obj-1"))
    );
}

#[tokio::test]
async fn a_call_times_out_with_its_key_and_a_stream_timeout_bounds_only_its_opening() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/status" {
            return Some(answer);
        }
        if request.path.ends_with("/publish") || request.query.contains("history=true") {
            tokio::time::sleep(Duration::from_secs(5)).await; // never answers in time
            return None;
        }
        answer.ndjson(&[], &[]).await;
        tokio::time::sleep(Duration::from_millis(400)).await;
        let _ = answer
            .line(&delivery(
                "btr_pub_late",
                "late",
                "MessageDelivery",
                json!({}),
            ))
            .await;
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(200)));
    let late = client
        .publish(ROOM, CHANNEL, "hi")
        .idempotency_key("pub-3")
        .await
        .unwrap_err();
    assert!(matches!(late, AgentApiError::Timeout { .. }), "{late:?}");
    assert_eq!(late.idempotency_key(), Some("pub-3"));
    let zero = client
        .publish(ROOM, CHANNEL, "hi")
        .timeout(Duration::ZERO)
        .await;
    assert!(matches!(zero, Err(AgentApiError::InvalidArgument(_))));
    let history = ListenQuery {
        history: Some(true),
        ..Default::default()
    };
    let opening = client.listen(ROOM, CHANNEL, &history).await.unwrap_err();
    assert!(
        matches!(opening, AgentApiError::Timeout { .. }),
        "{opening:?}"
    );
    let stream = client
        .listen(ROOM, CHANNEL, &ListenQuery::default())
        .await
        .unwrap();
    let seen: Vec<String> = stream
        .map(|message| message.unwrap().publication_id)
        .collect()
        .await;
    assert_eq!(
        seen,
        ["btr_pub_late"],
        "the stream outlives the call's timeout"
    );
}

#[tokio::test]
async fn a_route_an_older_agent_does_not_know_is_unsupported() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        let code = if request.path.ends_with("/memberships") {
            405
        } else {
            404
        };
        answer
            .raw(
                code,
                b"404 page not found",
                &[("content-type", "text/plain")],
            )
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let memberships = client.list_memberships(ROOM).await.unwrap_err();
    assert!(
        matches!(memberships, AgentApiError::Unsupported(_)),
        "{memberships:?}"
    );
    let room = client.get_room(ROOM).await.unwrap_err();
    assert!(matches!(room, AgentApiError::Unsupported(_)), "{room:?}");
}

#[tokio::test]
async fn nothing_answering_on_the_socket_is_local_agent_unavailable() {
    let directory = std::env::temp_dir().join(format!("beam-agent-missing-{}", std::process::id()));
    let client = BeamLocalAgentClient::with_socket(directory.join("missing.sock")).unwrap();
    match client.get_status().await.unwrap_err() {
        AgentApiError::LocalAgentUnavailable { address, .. } => {
            assert!(address.ends_with("missing.sock"), "{address}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_socket_this_user_may_not_open_says_so() {
    use std::os::unix::fs::PermissionsExt;
    let agent = FakeAgent::start(|_, answer| async move { Some(answer) }).await;
    let path = agent.socket_path.clone();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::os::unix::net::UnixStream::connect(&path).is_ok() {
        return; // The superuser opens any socket: there is nothing to refuse.
    }
    let client = client(&agent, None);
    match client.get_status().await.unwrap_err() {
        AgentApiError::LocalAgentUnavailable { address, message } => {
            assert_eq!(address, path.display().to_string());
            assert!(message.contains("this user may not open it"), "{message}");
            assert!(!message.contains("start it"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    assert!(agent.requests().is_empty());
}

#[tokio::test]
async fn a_stream_line_off_the_contract_is_an_agent_api_error() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer
            .ndjson(&[json!({"publication_id": "btr_pub_1"})], &[])
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let mut stream = client
        .listen(ROOM, CHANNEL, &ListenQuery::default())
        .await
        .unwrap();
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(matches!(error, AgentApiError::Api(_)), "{error:?}");
    assert!(
        error.to_string().contains("does not match the contract"),
        "{error}"
    );
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn dropping_a_listen_closes_its_connection() {
    let closed = Arc::new(AtomicBool::new(false));
    let flag = closed.clone();
    let agent = FakeAgent::start(move |_, mut answer| {
        let closed = flag.clone();
        async move {
            let lines = [
                delivery("btr_pub_1", "one", "MessageDelivery", json!({})),
                delivery("btr_pub_2", "two", "MessageDelivery", json!({})),
            ];
            answer.ndjson(&lines, &[]).await;
            // Keeps writing until the client goes away.
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_millis(25)).await;
                if answer.line(&json!({})).await.is_err() {
                    closed.store(true, Ordering::SeqCst);
                    break;
                }
            }
            None
        }
    })
    .await;
    let client = client(&agent, None);
    let mut stream = client
        .listen(ROOM, CHANNEL, &ListenQuery::default())
        .await
        .unwrap();
    stream.next().await.unwrap().unwrap();
    drop(stream);
    for _ in 0..200 {
        if closed.load(Ordering::SeqCst) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the agent still writes to the dropped stream");
}

#[tokio::test]
async fn request_honours_the_client_timeout_and_sends_its_json_body() {
    let agent = FakeAgent::start(|request, mut answer| async move {
        if request.path == "/v1/slow" {
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        answer.reply(200, json!({"ok": true})).await;
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(200)));
    let slow = client.request("GET", "/v1/slow").await.unwrap_err();
    assert!(matches!(slow, AgentApiError::Timeout { .. }), "{slow:?}");
    client
        .request("POST", "/v1/custom")
        .body(&json!({"a": 1}))
        .await
        .unwrap();
    let request = agent.requests().last().unwrap().clone();
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert_eq!(request.body, Some(json!({"a": 1})));
}

#[tokio::test]
async fn billing_refusals_the_agent_passes_through_keep_their_class() {
    let agent = FakeAgent::start(|_, mut answer| async move {
        answer
            .reply(402, error_body("insufficient_credits", "top up"))
            .await;
        None
    })
    .await;
    let client = client(&agent, None);
    let request = models::CreateRoomRequest {
        api_key: "beam_key".to_string(),
        ..Default::default()
    };
    let refused = client.create_room(&request).await.unwrap_err();
    assert!(
        matches!(refused, AgentApiError::InsufficientCredits(_)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_persistence_backend_needs_a_retention() {
    let agent = FakeAgent::start(|_, answer| async move { Some(answer) }).await;
    let client = client(&agent, None);
    let query = ListenQuery {
        persistence_backend: Some("local-encrypted".to_string()),
        ..Default::default()
    };
    let refused = client.listen(ROOM, CHANNEL, &query).await;
    assert!(matches!(refused, Err(AgentApiError::InvalidArgument(_))));
    assert!(agent.requests().is_empty());
}

// The Room platform.

const ROOM_CAPABILITIES: &[&str] = &[
    "btr.rooms",
    "btr.message.listen",
    "room-streams/v1",
    "btr.room.rpc",
    "btr.room.state",
];

/// A fake agent whose status lists the Room platform's capabilities.
async fn room_agent<F, Fut>(handler: F) -> FakeAgent
where
    F: Fn(Request, Answer) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Option<Answer>> + Send + 'static,
{
    let handler = Arc::new(handler);
    FakeAgent::start(move |request, mut answer| {
        let handler = handler.clone();
        async move {
            if request.path == "/v1/status" {
                answer.reply(200, status(ROOM_CAPABILITIES)).await;
                return None;
            }
            handler(request, answer).await
        }
    })
    .await
}

#[tokio::test]
async fn open_room_stream_hands_over_the_connection_both_ways() {
    let agent = room_agent(|request, mut answer| async move {
        if request.path != format!("/v1/rooms/{ROOM}/streams") {
            return Some(answer);
        }
        let head = [
            "HTTP/1.1 101 Switching Protocols",
            "connection: Upgrade",
            "upgrade: beam-room-stream/1",
            "beam-stream-id: 7",
            "beam-stream-member: btr_member_grace",
            "beam-stream-channel: btr_channel_s",
            "beam-stream-lane: sync/v1",
            "beam-stream-carrier: peer-stream/v1",
        ];
        answer
            .write(format!("{}\r\n\r\nhello ", head.join("\r\n")).as_bytes())
            .await
            .unwrap();
        // Echoes the stream upper-cased until the client ends it, then ends it too.
        loop {
            let chunk = answer.read().await;
            if chunk.is_empty() {
                break;
            }
            answer.write(&chunk.to_ascii_uppercase()).await.unwrap();
        }
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(200)));
    let request = models::StreamOpenRequest {
        member_id: "btr_member_grace".to_string(),
        lane: "sync/v1".to_string(),
        channel_id: None,
    };
    let mut stream = client.open_room_stream(ROOM, &request).await.unwrap();
    assert_eq!(
        (
            stream.stream_id(),
            stream.member_id(),
            stream.channel_id(),
            stream.lane(),
            stream.carrier()
        ),
        (
            Some("7"),
            Some("btr_member_grace"),
            Some("btr_channel_s"),
            Some("sync/v1"),
            Some("peer-stream/v1")
        )
    );
    let sent = agent.requests().last().unwrap().clone();
    assert_eq!(sent.header("connection"), Some("Upgrade"));
    assert_eq!(sent.header("upgrade"), Some("beam-room-stream/1"));
    assert_eq!(
        sent.body,
        Some(json!({"member_id": "btr_member_grace", "lane": "sync/v1"}))
    );
    // The timeout bounded the wait for the switch, not the stream's life.
    tokio::time::sleep(Duration::from_millis(300)).await;
    stream.write_all(b"abc").await.unwrap();
    stream.close_write().await.unwrap();
    let mut received = Vec::new();
    stream.read_to_end(&mut received).await.unwrap();
    assert_eq!(received, b"hello ABC");
}

#[tokio::test]
async fn accept_room_stream_is_none_when_nothing_came_and_the_wait_extends_the_timeout() {
    let agent = room_agent(|_, mut answer| async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        answer.raw(204, b"", &[]).await;
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(100)));
    assert!(client
        .accept_room_stream(ROOM, "sl_1", Some(1))
        .await
        .unwrap()
        .is_none());
    assert_eq!(agent.requests().last().unwrap().query, "wait_seconds=1");
}

#[tokio::test]
async fn call_method_answers_its_result_or_a_stream_of_its_events() {
    fn event(kind: &str, extra: Value) -> Value {
        let mut value = json!({"type": kind, "request_id": "req-1"});
        value
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        value
    }
    let agent = room_agent(|request, mut answer| async move {
        if request.path != format!("/v1/rooms/{ROOM}/requests") {
            return Some(answer);
        }
        if request.body.as_ref().unwrap()["stream"] == json!(true) {
            assert_eq!(request.header("accept"), Some("application/x-ndjson, application/json"));
            let lines = [event("accepted", json!({})), event("part", json!({"seq": 1})), event("final", json!({"payload": {"n": 2}}))];
            answer.ndjson(&lines, &[]).await;
            return None;
        }
        assert_eq!(request.header("accept"), Some("application/json"));
        tokio::time::sleep(Duration::from_millis(250)).await;
        let result = full("CallResult", json!({"request_id": "req-1", "parts": null, "final": event("final", json!({"payload": {"n": 2}}))}));
        answer.reply(200, result).await;
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(100)));
    // The call's deadline (timeout_ms) comes on top of the client's timeout.
    let input = models::CallInput {
        method: "embed/v1".to_string(),
        target_member_id: Some("m".to_string()),
        timeout_ms: Some(1_000),
        ..Default::default()
    };
    let result = client.call_method(ROOM, &input).await.unwrap();
    assert!(result.parts.is_empty());
    assert_eq!(result.final_.unwrap().payload, Some(json!({"n": 2})));
    let streamed = models::CallInput {
        stream: Some(true),
        ..input.clone()
    };
    let refused = client.call_method(ROOM, &streamed).await;
    assert!(
        matches!(refused, Err(AgentApiError::InvalidArgument(_))),
        "a stream has its own method"
    );
    let stream = client.call_method_stream(ROOM, &input).await.unwrap();
    let kinds: Vec<String> = stream.map(|event| event.unwrap().type_).collect().await;
    assert_eq!(kinds, ["accepted", "part", "final"]);
}

#[tokio::test]
async fn incoming_requests_stream_and_are_answered_with_their_claim() {
    let agent = room_agent(|request, mut answer| async move {
        if request.path == format!("/v1/rooms/{ROOM}/requests/incoming") {
            assert!(request.query.contains("stream=true"), "{}", request.query);
            assert!(request.query.contains("method=rank"), "{}", request.query);
            let incoming = json!({
                "room_id": ROOM,
                "request_id": "req-3",
                "caller_member_id": "btr_member_grace",
                "method": "rank",
                "deadline": "2026-12-13T10:00:00Z",
                "received_at": "2026-12-13T09:59:00Z",
                "payload": [3, 1, 2],
                "claim_token": "ct_1",
            });
            let lines = [
                json!({"type": "request", "request": incoming}),
                json!({"type": "cancel", "request_id": "r0"}),
            ];
            answer.ndjson(&lines, &[]).await;
            return None;
        }
        if request.path == format!("/v1/rooms/{ROOM}/requests/req-3/respond") {
            assert_eq!(
                request.body,
                Some(json!({"type": "final", "payload": [1, 2, 3], "claim_token": "ct_1"}))
            );
            answer
                .reply(200, full("RespondResult", json!({"ended": true})))
                .await;
            return None;
        }
        Some(answer)
    })
    .await;
    let client = client(&agent, None);
    let query = IncomingQuery {
        methods: Some(vec!["rank".to_string()]),
        ..Default::default()
    };
    let mut stream = client.incoming_requests_stream(ROOM, &query).await.unwrap();
    let mut answered = 0;
    while let Some(event) = stream.next().await {
        let event = event.unwrap();
        let Some(request) = event.request.filter(|_| event.type_ == "request") else {
            continue;
        };
        let mut payload: Vec<i64> =
            serde_json::from_value(request.payload.clone().unwrap()).unwrap();
        payload.sort();
        let respond: models::RespondInput = serde_json::from_value(json!({
            "type": "final",
            "payload": payload,
            "claim_token": request.claim_token,
        }))
        .unwrap();
        let done = client
            .respond_request(ROOM, &request.request_id, &respond)
            .await
            .unwrap();
        assert!(done.ended);
        answered += 1;
    }
    assert_eq!(answered, 1);
}

#[tokio::test]
async fn a_state_key_is_one_segment_and_a_write_waits_past_the_timeout() {
    let agent = room_agent(|request, mut answer| async move {
        if request.target != format!("/v1/rooms/{ROOM}/states/notes/keys/docs%2Fa%20b") {
            return Some(answer);
        }
        if request.method == "PUT" {
            assert_eq!(
                request.body,
                Some(json!({"value": {"title": "A"}, "if_absent": true, "wait_ms": 600}))
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
            answer
                .reply(200, full("StateWriteResult", json!({"outcome": "applied"})))
                .await;
        } else {
            answer.reply(200, full("StateEntryResult", json!({}))).await;
        }
        None
    })
    .await;
    let client = client(&agent, Some(Duration::from_millis(100)));
    let input = models::StateSetInput {
        value: json!({"title": "A"}),
        if_absent: Some(true),
        wait_ms: Some(600),
        ..Default::default()
    };
    let write = client
        .set_state_key(ROOM, "notes", "docs/a b", &input)
        .await
        .unwrap();
    assert_eq!(write.outcome, "applied");
    client
        .get_state_key(ROOM, "notes", "docs/a b")
        .await
        .unwrap();
    for refused in [
        client.get_state_key(ROOM, "notes", "..").await.map(|_| ()),
        client.get_state(ROOM, "a/b").await.map(|_| ()),
        client.get_state(ROOM, " ").await.map(|_| ()),
    ] {
        assert!(
            matches!(refused, Err(AgentApiError::InvalidArgument(_))),
            "{refused:?}"
        );
    }
}

#[tokio::test]
async fn publish_sends_envelope_v2_and_provenance_reads_the_keeper() {
    fn message(publication_id: &str, extra: Value) -> Value {
        let mut value = full(
            "MessageDelivery",
            json!({"publication_id": publication_id, "payload": "aGk="}),
        );
        let object = value.as_object_mut().unwrap();
        for name in [
            "content_verified",
            "source",
            "envelope_version",
            "mentions_source",
        ] {
            object.remove(name);
        }
        object.extend(extra.as_object().unwrap().clone());
        value
    }
    let agent = room_agent(|request, mut answer| async move {
        if request.path.ends_with("/publish") {
            answer.reply(200, full("PublishResult", json!({"channel_seq": 12}))).await;
            return None;
        }
        if request.path.ends_with("/listen") {
            let lines = [
                // An agent before the keeper leaves content_verified out.
                message("btr_pub_1", json!({})),
                message("btr_pub_2", json!({"content_verified": true, "envelope_version": 2})),
                message(
                    "btr_pub_3",
                    json!({"content_verified": false, "source": {"kind": "keeper", "member_id": "btr_member_keeper"}}),
                ),
            ];
            answer.ndjson(&lines, &[]).await;
            return None;
        }
        Some(answer)
    })
    .await;
    let client = client(&agent, None);
    let relates_to: models::RelatesTo = serde_json::from_value(
        json!({"type": "reaction", "publication_id": "btr_pub_1", "key": "+1"}),
    )
    .unwrap();
    let result = client
        .publish(
            ROOM,
            CHANNEL,
            Message::text("@grace done")
                .kind("task.done")
                .schema_ref("acme/task@1")
                .reply_to("btr_pub_1")
                .thread_root("btr_pub_0")
                .mentions(["grace"])
                .correlation_id("c-1")
                .relates_to(relates_to)
                .envelope(models::PublishRequestEnvelope::V2),
        )
        .await
        .unwrap();
    assert_eq!(result.channel_seq, Some(12));
    assert_eq!(
        agent
            .requests()
            .iter()
            .find(|request| request.path.ends_with("/publish"))
            .unwrap()
            .body,
        Some(json!({
            "literal": "@grace done",
            "content_type": "text/plain",
            "persistence": {"mode": "none"},
            "kind": "task.done",
            "schema_ref": "acme/task@1",
            "reply_to_publication_id": "btr_pub_1",
            "thread_root_publication_id": "btr_pub_0",
            "mentions": ["grace"],
            "correlation_id": "c-1",
            "relates_to": {"type": "reaction", "publication_id": "btr_pub_1", "key": "+1"},
            "envelope": "v2",
        }))
    );
    let stream = client
        .listen(ROOM, CHANNEL, &ListenQuery::default())
        .await
        .unwrap();
    let seen: Vec<(Option<bool>, Option<String>, i64, bool)> = stream
        .map(|message| {
            let message = message.unwrap();
            let provenance = message_provenance(&message);
            (
                provenance.verified,
                provenance.keeper_member_id,
                provenance.envelope_version,
                is_unverified_content(&message),
            )
        })
        .collect()
        .await;
    assert_eq!(
        seen,
        [
            (None, None, 1, false),
            (Some(true), None, 2, false),
            (Some(false), Some("btr_member_keeper".to_string()), 1, true),
        ]
    );
}
