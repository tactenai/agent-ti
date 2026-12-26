//! Replicas sharing one Postgres store: leases, takeover and fencing, at the store
//! (`sessions/shared-store` in the workspace's add-ti-shared-store). Skipped without
//! TEST_DATABASE_URL, except under CI.
use agent_ti_core::Message;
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
fn create(id: &str) -> CreateSession {
    CreateSession {
        scope: scope(),
        session_id: id.into(),
        request_key: id.into(),
        profile: "chat".into(),
        config_version: "test".into(),
        origin: json!({"trigger":"user"}),
        metadata: json!({}),
        child: None,
    }
}
fn submit(id: &str, key: &str) -> Submit {
    Submit {
        scope: scope(),
        session_id: id.into(),
        request_key: key.into(),
        fingerprint: digest(&json!(key)),
        input: key.into(),
        turn_id: key.into(),
        traceparent: None,
        reply: None,
        when_busy: None,
        images: vec![],
        files: vec![],
    }
}
fn done(text: &str) -> Completion {
    Completion {
        status: "completed".into(),
        messages: vec![Message::text("assistant", text)],
        error: None,
        code: None,
        input_tokens: 0,
        output_tokens: 0,
        message_id: None,
        partial: None,
    }
}
fn unsafe_call() -> Operation {
    Operation {
        id: "tool:1".into(),
        kind: "tool".into(),
        input: json!({"name": "send_email"}),
        unsafe_effect: true,
        event: None,
    }
}

/// Two replicas, r0 and r1, on one fresh schema.
async fn pair() -> Option<(String, String, AgentStore, AgentStore)> {
    let url = testing::postgres_url()?;
    let agent = testing::fresh_agent();
    let a = AgentStore::open_postgres(&url, &agent, limits())
        .await
        .unwrap();
    let b = AgentStore::open_postgres(&url, &agent, limits())
        .await
        .unwrap();
    a.register("r0").await.unwrap();
    b.register("r1").await.unwrap();
    Some((url, agent, a, b))
}

async fn claim_next(store: &AgentStore) -> Option<Work> {
    let next = store.runnable(10).await.unwrap().into_iter().next()?;
    store.claim(&next.command_id).await.unwrap()
}

#[tokio::test]
async fn a_lapsed_lease_is_taken_over_and_the_stale_runner_is_fenced() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    let id = "ti.r0.1";
    a.create(create(id)).await.unwrap();
    a.admit(submit(id, "first")).await.unwrap();
    let on_a = claim_next(&a).await.expect("r0 runs what it admitted");
    assert_eq!(
        a.prepare(&on_a, unsafe_call()).await.unwrap(),
        Prepared::Run
    );

    // r0 stops renewing. Until its lease lapses, r1 leaves its run alone.
    assert_eq!(b.requeue_expired().await.unwrap(), 0);
    a.age_lease(LEASE_MS + 1_000).await;
    assert_eq!(b.requeue_expired().await.unwrap(), 1);
    let on_b = claim_next(&b).await.expect("r1 takes the run over");
    assert_eq!(on_b.command_id, on_a.command_id);
    assert!(on_b.attempt > on_a.attempt);
    // The unsafe call r0 prepared has no result, so r1 doesn't make it again.
    assert_eq!(
        b.prepare(&on_b, unsafe_call()).await.unwrap(),
        Prepared::Interrupted
    );

    // r0 comes back: every write of its run is refused.
    assert_eq!(
        a.record(&on_a, "tool:1", json!({"sent": true}), None).await,
        Err(StoreError::Fenced)
    );
    assert_eq!(
        a.finish(&on_a, done("from r0")).await,
        Err(StoreError::Fenced)
    );
    b.finish(&on_b, done("from r1")).await.unwrap();

    let page = b.transcript(&scope(), id, i64::MAX, 100).await.unwrap();
    let said: Vec<&str> = page
        .entries
        .iter()
        .map(|e| e.message.content.as_str())
        .collect();
    assert_eq!(said, ["first", "from r1"]);
    a.close().await;
    b.close().await;
    testing::drop_schema(&url, &agent).await;
}

#[tokio::test]
async fn a_replica_runs_what_it_admitted_first_and_others_after_a_grace() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    let id = "ti.r0.2";
    a.create(create(id)).await.unwrap();
    a.admit(submit(id, "hello")).await.unwrap();
    assert!(
        b.runnable(10).await.unwrap().is_empty(),
        "r1 waits for r0, which its client streams from"
    );
    assert_eq!(a.runnable(10).await.unwrap().len(), 1);
    a.close().await;
    b.close().await;
    testing::drop_schema(&url, &agent).await;
}

#[tokio::test]
async fn a_restarted_process_takes_its_name_over_and_the_old_one_finds_out() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    let c = AgentStore::open_postgres(&url, &agent, limits())
        .await
        .unwrap();
    c.register("r0").await.unwrap();
    assert!(c.heartbeat().await.unwrap());
    // The old process finds its name taken.
    assert!(!a.heartbeat().await.unwrap());
    for store in [a, b, c] {
        store.close().await;
    }
    testing::drop_schema(&url, &agent).await;
}

#[tokio::test]
async fn a_restart_queues_only_its_own_runs_again() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    for (id, store) in [("ti.r0.3", &a), ("ti.r1.4", &b)] {
        store.create(create(id)).await.unwrap();
        store.admit(submit(id, id)).await.unwrap();
        claim_next(store).await.unwrap();
    }
    // r0's process restarts: its run goes back on the queue; r1's keeps running.
    assert_eq!(a.recover().await.unwrap(), 1);
    assert_eq!(b.requeue_expired().await.unwrap(), 0);
    a.close().await;
    b.close().await;
    testing::drop_schema(&url, &agent).await;
}

/// A claim whose commit's answer was lost leaves a command running that nobody runs. Only that one
/// goes back on the queue: not one this process runs, another replica's, or a successor's.
#[tokio::test]
async fn only_a_command_nobody_runs_is_queued_again() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    let mut claimed = vec![];
    for (id, store) in [("ti.r0.6", &a), ("ti.r0.7", &a), ("ti.r1.8", &b)] {
        store.create(create(id)).await.unwrap();
        store.admit(submit(id, id)).await.unwrap();
        claimed.push(claim_next(store).await.unwrap());
    }
    let live = [claimed[0].command_id.clone()];
    assert_eq!(a.requeue_orphans(&live).await.unwrap(), 1);
    let again = claim_next(&a).await.unwrap();
    assert_eq!(again.command_id, claimed[1].command_id);
    a.finish(&claimed[0], done("still mine")).await.unwrap();

    let c = AgentStore::open_postgres(&url, &agent, limits())
        .await
        .unwrap();
    c.register("r0").await.unwrap();
    assert_eq!(a.requeue_orphans(&[]).await.unwrap(), 0);
    for store in [a, b, c] {
        store.close().await;
    }
    testing::drop_schema(&url, &agent).await;
}

async fn wait(n: &mut Notices) -> Notice {
    tokio::time::timeout(std::time::Duration::from_secs(5), n.next())
        .await
        .expect("a notice in time")
        .unwrap()
}

#[tokio::test]
async fn commits_and_cancels_reach_the_other_replica_and_not_their_own() {
    let Some((url, agent, a, b)) = pair().await else {
        return;
    };
    let mut on_a = a.notices().await.unwrap().unwrap();
    let mut on_b = b.notices().await.unwrap().unwrap();
    let id = "ti.r0.5";
    a.create(create(id)).await.unwrap();
    a.admit(submit(id, "hello")).await.unwrap();
    let Notice::Events { session, sequence } = wait(&mut on_b).await else {
        panic!("an events notice first");
    };
    assert_eq!(session, id);
    let events = b.events_since(id, 0, 100).await.unwrap();
    assert_eq!(events.last().unwrap().sequence, sequence);

    let run = claim_next(&a).await.unwrap();
    // A cancel sent to r1 names r0's run, and only r0 needs it.
    let running = b.cancel(&scope(), id, "stop").await.unwrap();
    assert_eq!(running, vec![run.command_id.clone()]);
    loop {
        match wait(&mut on_a).await {
            Notice::Cancel(commands) => {
                assert_eq!(commands, vec![run.command_id.clone()]);
                break;
            }
            Notice::Events { .. } => {}
        }
    }
    // r0 never hears its own commits back.
    let mine = tokio::time::timeout(std::time::Duration::from_millis(300), on_a.next()).await;
    assert!(mine.is_err(), "no notice of r0's own commits: {mine:?}");
    a.close().await;
    b.close().await;
    testing::drop_schema(&url, &agent).await;
}

/// A prompt's files reach its user message on Postgres as on SQLite, with their text, and a
/// steered prompt's too.
#[tokio::test]
async fn a_prompts_files_go_with_its_message_on_postgres() {
    let Some((_, _, a, _)) = pair().await else {
        return;
    };
    let id = a.create(create("ti.r0.files")).await.unwrap().0.session_id;
    let mut prompt = submit(&id, "p");
    prompt.input = "汇总".into();
    prompt.files = vec![agent_ti_core::FileRef {
        upload_id: "upl_1".into(),
        name: "notes.md".into(),
        path: "uploads/notes.md".into(),
        mime_type: "text/markdown".into(),
        size: 9,
        text: Some("# notes".into()),
        excerpt: false,
    }];
    a.admit(prompt.clone()).await.unwrap();
    let work = claim_next(&a).await.unwrap();
    let history = a.history(&work).await.unwrap();
    let user = history.iter().find(|m| m.role == "user").unwrap();
    assert_eq!(user.content, "汇总");
    assert_eq!(user.files, prompt.files);
}

/// A NUL, as some PDFs' text and any binary a tool prints hold, which Postgres can't store: the
/// prompt runs, and the run's tool result and answer are kept, all without it.
#[tokio::test]
async fn a_nul_in_a_prompt_or_a_result_never_stops_the_agent() {
    let Some((_, _, a, _)) = pair().await else {
        return;
    };
    let id = a.create(create("ti.r0.nul")).await.unwrap().0.session_id;
    let mut prompt = submit(&id, "p");
    prompt.input = "what is\0 due".into();
    prompt.files = vec![agent_ti_core::FileRef {
        upload_id: "upl_1".into(),
        name: "invoice.pdf".into(),
        path: "uploads/invoice.pdf".into(),
        mime_type: "application/pdf".into(),
        size: 9,
        text: Some("VDU7JVQ2\u{0}0001".into()),
        excerpt: true,
    }];
    a.admit(prompt).await.unwrap();
    let work = claim_next(&a).await.unwrap();
    let history = a.history(&work).await.unwrap();
    let user = history.iter().find(|m| m.role == "user").unwrap();
    assert_eq!(user.content, "what is due");
    assert_eq!(user.files[0].text.as_deref(), Some("VDU7JVQ20001"));
    let mut completion = done("$211\0.60");
    completion.messages.insert(
        0,
        Message::tool("c1", agent_ti_core::ToolOutcome::ok("bin\u{0}ary")),
    );
    a.finish(&work, completion).await.unwrap();
}
