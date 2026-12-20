//! Images in a model request. A user message names its images; the bytes stay beside the session
//! (`session_images`) and join the message only for the request. The latest few image-bearing
//! messages keep their images, so a long conversation doesn't resend every picture each round.
use crate::agents::Agent;
use agent_ti_core::Message;
use agent_ti_store::{StoreResult, UserScope};

/// The user messages, newest first, whose images reach the model.
pub const WINDOW: usize = 3;

/// The note an image leaves in its message once it's out of the window, or gone.
pub fn omitted(mime_type: &str) -> String {
    agent_ti_core::omitted_image(mime_type)
}

/// Keeps the images of the newest `WINDOW` image-bearing user messages, with their bytes, and
/// turns every other image into a note in its message's text.
pub async fn prepare(
    agent: &Agent,
    scope: &UserScope,
    session_id: &str,
    messages: &mut [Message],
) -> StoreResult<()> {
    // User messages and tool results each keep their own window; agent_ti_core's view applies
    // the tool results' again on every round, with the pictures this run adds.
    let (mut kept, mut kept_tool) = (0, 0);
    for m in messages.iter_mut().rev() {
        if m.images.is_empty() {
            continue;
        }
        match m.role.as_str() {
            "user" if kept < WINDOW => kept += 1,
            "tool" if kept_tool < agent_ti_core::TOOL_IMAGE_WINDOW => kept_tool += 1,
            "user" | "tool" => to_notes(m),
            _ => {}
        }
    }
    fill(agent, scope, session_id, messages).await
}

/// Puts the bytes into every image `messages` still carry; one whose bytes are gone becomes a note.
/// Files become their notes and text in their message's text, as the model reads them.
pub async fn fill(
    agent: &Agent,
    scope: &UserScope,
    session_id: &str,
    messages: &mut [Message],
) -> StoreResult<()> {
    render_files(messages);
    let ids: Vec<String> = messages
        .iter()
        .flat_map(|m| {
            m.images
                .iter()
                .filter(|i| i.data.is_none())
                .map(|i| i.id.clone())
        })
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let found = agent
        .store
        .images_for_model(scope, session_id, &ids)
        .await?;
    for m in messages.iter_mut() {
        let mut missing = Vec::new();
        for image in &mut m.images {
            if image.data.is_none() {
                match found.get(&image.id) {
                    Some((_, data)) => image.data = Some(data.clone()),
                    None => missing.push(image.id.clone()),
                }
            }
        }
        if !missing.is_empty() {
            let gone: Vec<_> = m
                .images
                .iter()
                .filter(|i| missing.contains(&i.id))
                .map(|i| omitted(&i.mime_type))
                .collect();
            m.images.retain(|i| !missing.contains(&i.id));
            append(m, &gone);
        }
    }
    Ok(())
}

/// Each user message's files, for a model request: after the typed text, a note per file and the
/// text its part carried, inside `<file>` so it stays apart from what the person typed. File text
/// stays in the message on every round, as text does, until compaction summarizes it.
pub fn render_files(messages: &mut [Message]) {
    for m in messages.iter_mut() {
        if m.role == "user" && !m.files.is_empty() {
            m.content = agent_ti_core::with_files(&m.content, &m.files, false);
            m.files.clear();
        }
    }
}

fn to_notes(m: &mut Message) {
    let notes: Vec<_> = m.images.iter().map(|i| omitted(&i.mime_type)).collect();
    m.images.clear();
    append(m, &notes);
}

fn append(m: &mut Message, notes: &[String]) {
    if notes.is_empty() {
        return;
    }
    let notes = notes.join(" ");
    if m.content.is_empty() {
        m.content = notes;
    } else {
        m.content = format!("{}\n{notes}", m.content);
    }
}
