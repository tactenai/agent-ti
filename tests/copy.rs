//! `agent-ti store copy`, at the store: a SQLite store moves into an empty Postgres schema with
//! every session, message, event and tool record, and reads back the same. Skipped without
//! TEST_DATABASE_URL, except under CI.
use agent_ti_core::{Message, ToolCall};
use agent_ti_store::*;
use serde_json::json;

fn scope() -> UserScope {
    UserScope {
        tenant_id: "a".into(),
        agent_id: "ti".into(),
        user_id: "alice".into(),
    }
}
fn limits() -> StoreLimits {
    StoreLimits {
        max_sessions_per_tenant: 100,
        max_sessions_per_user: 100,
        max_queued_per_tenant: 100,
        max_queued_per_session: 10,
        max_input_bytes: 1024,
        restart_limit: 5,
    }
}

#[tokio::test]
async fn a_sqlite_store_moves_into_postgres_and_reads_back_the_same() {
    let Some(url) = testing::postgres_url() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ti.sqlite");
    let agent = testing::fresh_agent();
    let id = format!("{agent}.r0.1");
    {
        let local = AgentStore::open(&path, &agent, limits()).await.unwrap();
        local
            .create(CreateSession {
                scope: scope(),
                session_id: id.clone(),
                request_key: "c".into(),
                profile: "chat".into(),
                config_version: "test".into(),
                origin: json!({"trigger":"user"}),
                metadata: json!({"title": "Plans"}),
                child: None,
            })
            .await
            .unwrap();
        local
            .admit(Submit {
                scope: scope(),
                session_id: id.clone(),
                request_key: "p".into(),
                fingerprint: digest(&json!("look it up")),
                input: "look it up".into(),
                turn_id: "t1".into(),
                traceparent: None,
                reply: None,
                when_busy: None,
                images: vec![],
                files: vec![],
            })
            .await
            .unwrap();
        let next = local.runnable(10).await.unwrap().remove(0);
        let work = local.claim(&next.command_id).await.unwrap().unwrap();
        let call = Message {
            tool_calls: vec![ToolCall {
                id: "call_1".into(),
                name: "search".into(),
                arguments: json!({"q": "plans"}),
            }],
            ..Message::text("assistant", "")
        };
        let result = Message {
            tool_call_id: Some("call_1".into()),
            ..Message::text("tool", "the blue plan")
        };
        local
            .finish(
                &work,
                Completion {
                    status: "completed".into(),
                    messages: vec![
                        call,
                        result,
                        Message::text("assistant", "We chose the blue plan."),
                    ],
                    error: None,
                    code: None,
                    input_tokens: 3,
                    output_tokens: 4,
                    message_id: None,
                    partial: None,
                },
            )
            .await
            .unwrap();
        local.close().await;
    }
    let shared = AgentStore::open_postgres(&url, &agent, limits())
        .await
        .unwrap();
    let copied = shared.copy_from_sqlite(&path).await.unwrap();
    assert_eq!(copied.rows["sessions"], 1);
    assert!(copied.rows["messages"] >= 4 && copied.rows["events"] > 0);
    // Copying again would write over a store with sessions: refused.
    assert_eq!(
        shared.copy_from_sqlite(&path).await,
        Err(StoreError::Conflict)
    );

    let local = AgentStore::open(&path, &agent, limits()).await.unwrap();
    let listed = |sessions: Vec<Session>| {
        sessions
            .into_iter()
            .map(|s| (s.session_id, s.metadata, s.status))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        listed(shared.list(&scope(), "", 100).await.unwrap()),
        listed(local.list(&scope(), "", 100).await.unwrap())
    );
    let said = |page: TranscriptPage| {
        page.entries
            .into_iter()
            .map(|e| (e.sequence, e.message.role, e.message.content))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        said(
            shared
                .transcript(&scope(), &id, i64::MAX, 100)
                .await
                .unwrap()
        ),
        said(
            local
                .transcript(&scope(), &id, i64::MAX, 100)
                .await
                .unwrap()
        )
    );
    let tool = shared.tool_payload(&scope(), &id, "call_1").await.unwrap();
    assert!(tool.is_some());
    assert_eq!(
        tool,
        local.tool_payload(&scope(), &id, "call_1").await.unwrap()
    );
    let events = |e: Vec<DurableEvent>| {
        e.into_iter()
            .map(|e| (e.sequence, e.payload))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        events(shared.events(&scope(), &id, 0, 100).await.unwrap()),
        events(local.events(&scope(), &id, 0, 100).await.unwrap())
    );
    // New work numbers on after the copied commands.
    shared.register("r1").await.unwrap();
    let again = shared
        .admit(Submit {
            scope: scope(),
            session_id: id.clone(),
            request_key: "p2".into(),
            fingerprint: digest(&json!("and then")),
            input: "and then".into(),
            turn_id: "t2".into(),
            traceparent: None,
            reply: None,
            when_busy: None,
            images: vec![],
            files: vec![],
        })
        .await
        .unwrap();
    assert!(again.ordinal > 1);
    local.close().await;
    shared.close().await;
    testing::drop_schema(&url, &agent).await;
}
