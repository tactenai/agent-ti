//! The session archive's outbox in the store (migration 0013): rows written with the change they
//! describe, numbered per session, kept across a restart, and numbered for sessions from before
//! the archive was turned on. The shipping itself is the workspace's contract suite's.
use agent_ti_store::*;
use serde_json::json;
use std::path::Path;

fn scope(user: &str) -> UserScope {
    UserScope {
        tenant_id: "ten_a".into(),
        agent_id: "assistant".into(),
        user_id: user.into(),
    }
}
fn limits() -> StoreLimits {
    StoreLimits {
        max_sessions_per_tenant: 10_000,
        max_sessions_per_user: 1000,
        max_queued_per_tenant: 128,
        max_queued_per_session: 16,
        max_input_bytes: 32 * 1024,
        restart_limit: 2,
    }
}
async fn open(path: &Path) -> AgentStore {
    agent_ti_store::testing::open(path, "assistant", limits())
        .await
        .unwrap()
}
fn create(user: &str, id: &str) -> CreateSession {
    CreateSession {
        scope: scope(user),
        session_id: id.into(),
        request_key: format!("k-{id}"),
        profile: "chat".into(),
        config_version: "test".into(),
        origin: json!({"trigger":"user"}),
        metadata: json!({}),
        child: None,
    }
}
fn submit(user: &str, id: &str, key: &str) -> Submit {
    Submit {
        scope: scope(user),
        session_id: id.into(),
        request_key: key.into(),
        fingerprint: digest(&json!(key)),
        input: format!("hello {key}"),
        turn_id: key.into(),
        traceparent: None,
        reply: None,
        when_busy: None,
        images: vec![],
        files: vec![],
    }
}
/// An input, admitted and claimed, which is when the store writes the user's message.
async fn say(store: &AgentStore, user: &str, id: &str, key: &str) {
    store.admit(submit(user, id, key)).await.unwrap();
    let next = store
        .runnable(10)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("runnable");
    let work = store
        .claim(&next.command_id)
        .await
        .unwrap()
        .expect("claimed");
    let done = Completion {
        status: "completed".into(),
        messages: vec![],
        error: None,
        code: None,
        input_tokens: 0,
        output_tokens: 0,
        message_id: None,
        partial: None,
    };
    store.finish(&work, done).await.unwrap();
}
async fn kinds(store: &AgentStore, id: &str) -> Vec<(i64, String)> {
    let (_, rows) = store
        .archive_batch(id, 100)
        .await
        .unwrap()
        .expect("the session");
    rows.into_iter().map(|r| (r.seq, r.kind)).collect()
}

#[tokio::test]
async fn nothing_is_numbered_until_the_archive_is_on() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("a.sqlite")).await;
    store
        .create(create("alice", "assistant.r0.1"))
        .await
        .unwrap();
    assert_eq!(store.archive_lag().await.unwrap().0, 0);
}

#[tokio::test]
async fn existing_sessions_are_numbered_once_then_changes_follow() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.sqlite");
    let store = open(&path).await;
    store
        .create(create("alice", "assistant.r0.1"))
        .await
        .unwrap();
    say(&store, "alice", "assistant.r0.1", "one").await;
    assert!(
        store.archive_enable().await.unwrap(),
        "the first start numbers what's there"
    );
    assert!(!store.archive_enable().await.unwrap(), "and only the first");
    assert_eq!(
        kinds(&store, "assistant.r0.1").await,
        vec![(1, "session.created".into()), (2, "message".into())]
    );

    // A change after it's on: written with the change, and numbered after the backfill.
    say(&store, "alice", "assistant.r0.1", "two").await;
    store
        .update(
            &scope("alice"),
            "assistant.r0.1",
            None,
            Some(json!({"title":"Plans"})),
            false,
        )
        .await
        .unwrap();
    store.create(create("bob", "assistant.r0.2")).await.unwrap();
    assert_eq!(
        kinds(&store, "assistant.r0.1").await,
        vec![
            (1, "session.created".into()),
            (2, "message".into()),
            (3, "message".into()),
            (4, "session.updated".into())
        ]
    );
    assert_eq!(
        kinds(&store, "assistant.r0.2").await,
        vec![(1, "session.created".into())]
    );

    // A crash before shipping loses nothing: the rows are in the file.
    drop(store);
    let store = open(&path).await;
    assert_eq!(store.archive_lag().await.unwrap().0, 5);
    store.archive_trim("assistant.r0.1", 3).await.unwrap();
    assert_eq!(
        kinds(&store, "assistant.r0.1").await,
        vec![(4, "session.updated".into())]
    );
    let (header, _) = store
        .archive_batch("assistant.r0.1", 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.name, "Plans");
}

#[tokio::test]
async fn a_deleted_session_takes_its_rows_and_holds_stop_retention() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("a.sqlite")).await;
    store.archive_enable().await.unwrap();
    for (user, id) in [
        ("alice", "assistant.r0.1"),
        ("carol", "assistant.r0.2"),
        ("carol", "assistant.r0.3"),
    ] {
        store.create(create(user, id)).await.unwrap();
    }
    let carols = store
        .archive_matching("ten_a", "owner", "carol", "")
        .await
        .unwrap();
    assert_eq!(carols.len(), 2);
    for (agent, id, _) in carols {
        store.archive_delete("ten_a", &agent, &id).await.unwrap();
    }
    assert!(matches!(
        store.state(&scope("carol"), "assistant.r0.2").await,
        Err(StoreError::NotFound)
    ));
    assert!(store.state(&scope("alice"), "assistant.r0.1").await.is_ok());
    assert_eq!(
        store.archive_pending(10).await.unwrap(),
        vec!["assistant.r0.1".to_string()]
    );

    // A closed session under a hold survives the store's own retention.
    store
        .update(&scope("alice"), "assistant.r0.1", None, None, true)
        .await
        .unwrap();
    store
        .archive_set_holds(&[ArchiveHold {
            tenant_id: "ten_a".into(),
            scope: "owner".into(),
            owner_user_id: "alice".into(),
        }])
        .await
        .unwrap();
    let pruned = store.prune(None, Some(i64::MAX)).await.unwrap();
    assert_eq!(pruned.closed_sessions, 0);
    store.archive_set_holds(&[]).await.unwrap();
    assert_eq!(
        store
            .prune(None, Some(i64::MAX))
            .await
            .unwrap()
            .closed_sessions,
        1
    );
}

#[tokio::test]
async fn a_continued_session_starts_with_its_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("a.sqlite")).await;
    store.archive_enable().await.unwrap();
    let history = vec![
        agent_ti_core::Message::text("user", "What did we pick?"),
        agent_ti_core::Message::text("assistant", "The blue plan."),
    ];
    store
        .create_continued(
            create("alice", "assistant.r0.9"),
            "assistant.gone.4",
            &history,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .continuation_of(&scope("alice"), "assistant.gone.4")
            .await
            .unwrap()
            .as_deref(),
        Some("assistant.r0.9")
    );
    assert_eq!(
        store
            .continuation_of(&scope("bob"), "assistant.gone.4")
            .await
            .unwrap(),
        None
    );
    let (header, rows) = store
        .archive_batch("assistant.r0.9", 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.continues_from.as_deref(), Some("assistant.gone.4"));
    assert_eq!(
        rows.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>(),
        ["session.created", "message", "message"]
    );
    assert_eq!(
        rows[2].message.as_ref().unwrap().message.content,
        "The blue plan."
    );
}
