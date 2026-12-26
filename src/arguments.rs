//! Arguments a model quoted. Some models, through some APIs, send an object or an array nested in
//! a tool's arguments as a string of JSON: `"params": "{\"kind\": …}"`. They do it again on every
//! retry, so the schema's refusal never helps them. Where the schema takes only an object or an
//! array, and the string is exactly that, there's one thing it can mean.
//!
//! And request IDs a model made up: see [`scope_request_id`].

use serde_json::Value;

/// Schemas and arguments nest; the depth is bounded so neither decides how far this goes.
const MAX_DEPTH: usize = 6;

/// Unquotes, in place, each string that stands where `schema` takes only an object or an array and
/// that parses as one. Everything else stays as the model sent it, for the validator to judge.
/// Says whether anything changed.
pub fn unquote(schema: &Value, arguments: &mut Value) -> bool {
    walk(schema, arguments, MAX_DEPTH)
}

fn walk(schema: &Value, value: &mut Value, depth: usize) -> bool {
    if depth == 0 {
        return false;
    }
    let mut changed = false;
    if let Value::String(text) = &*value
        && let Ok(parsed) = serde_json::from_str::<Value>(text)
        && takes_only(schema, &parsed)
    {
        *value = parsed;
        changed = true;
    }
    match value {
        Value::Object(map) => {
            if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
                for (name, property) in properties {
                    if let Some(v) = map.get_mut(name) {
                        changed |= walk(property, v, depth - 1);
                    }
                }
            }
        }
        Value::Array(list) => {
            if let Some(items) = schema.get("items") {
                for v in list {
                    changed |= walk(items, v, depth - 1);
                }
            }
        }
        _ => {}
    }
    changed
}

/// Whether the schema names the container's type and no string: one that also takes a string may
/// have been sent the text it wanted.
fn takes_only(schema: &Value, parsed: &Value) -> bool {
    let wanted = match parsed {
        Value::Object(_) => "object",
        Value::Array(_) => "array",
        _ => return false,
    };
    match schema.get("type") {
        Some(Value::String(t)) => t == wanted,
        Some(Value::Array(types)) => {
            types.iter().any(|t| t == wanted) && !types.iter().any(|t| t == "string")
        }
        _ => false,
    }
}

/// Makes the `request_id` of a module's `<prefix>_act` call its conversation's own.
///
/// A module answers an ID it has seen from this person with what it did then, and does nothing. A
/// model makes its IDs from what it's doing (`note-role-001`), so another conversation's call can
/// carry the same one, and what the person asked for is lost while the answer says it's done.
/// Within the conversation the same ID still becomes the same ID, so a retry stays one.
///
/// Only the ontology's tool is touched, told by its name and shape: elsewhere a `request_id` can
/// be anything, such as the request t10-ops looks up.
pub fn scope_request_id(tool: &str, schema: &Value, session_id: &str, arguments: &mut Value) {
    let shaped = ["action", "check", "request_id"]
        .iter()
        .all(|name| schema["properties"].get(name).is_some());
    if !tool.ends_with("_act") || !shaped {
        return;
    }
    if let Some(Value::String(id)) = arguments.get_mut("request_id") {
        // 71 characters, within the 100 a module takes.
        *id = agent_ti_store::digest(&(session_id, id.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn act() -> Value {
        json!({"type": "object", "properties": {
            "action": {"type": "string"},
            "params": {"type": "object"},
            "maybe": {"type": ["object", "null"]},
            "either": {"type": ["object", "string"]},
            "any": {},
            "drafts": {"type": "array", "items": {"type": "object", "properties": {"params": {"type": "object"}}}}
        }})
    }

    fn after(mut arguments: Value) -> (bool, Value) {
        let changed = unquote(&act(), &mut arguments);
        (changed, arguments)
    }

    #[test]
    fn a_quoted_object_or_array_is_unquoted() {
        assert_eq!(
            after(json!({"action": "memory.note", "params": "{\"text\": \"{\\\"a\\\": 1}\"}"})),
            // What's inside is the user's text, and stays text.
            (
                true,
                json!({"action": "memory.note", "params": {"text": "{\"a\": 1}"}})
            )
        );
        assert_eq!(
            after(json!({"maybe": "{\"a\": 1}"})).1,
            json!({"maybe": {"a": 1}})
        );
        // A quoted list whose entries hold quoted objects too.
        assert_eq!(
            after(json!({"drafts": "[{\"params\": \"{\\\"a\\\": 1}\"}]"})).1,
            json!({"drafts": [{"params": {"a": 1}}]})
        );
    }

    #[test]
    fn a_request_id_is_its_conversations_own() {
        let schema = json!({"properties": {"action": {}, "check": {}, "request_id": {}}});
        let sent = |tool: &str, schema: &Value, session: &str, id: &str| {
            let mut arguments = json!({"action": "memory.note", "request_id": id});
            scope_request_id(tool, schema, session, &mut arguments);
            arguments["request_id"].as_str().unwrap().to_owned()
        };
        let first = sent("memory_act", &schema, "s1", "note-role-001");
        assert_eq!(first, sent("memory_act", &schema, "s1", "note-role-001"));
        assert_ne!(first, sent("memory_act", &schema, "s2", "note-role-001"));
        assert_ne!(first, sent("memory_act", &schema, "s1", "note-role-002"));
        assert!((8..=100).contains(&first.len()));

        // Not the ontology's tool: the ID means what it says.
        let lookup = json!({"properties": {"request_id": {}, "turn_id": {}}});
        assert_eq!(sent("ops_logs", &lookup, "s1", "req_1"), "req_1");
        assert_eq!(sent("ops_act", &lookup, "s1", "req_1"), "req_1");
        assert_eq!(sent("find", &schema, "s1", "req_1"), "req_1");

        let mut none = json!({"action": "memory.note", "check": true});
        scope_request_id("memory_act", &schema, "s1", &mut none);
        assert_eq!(none, json!({"action": "memory.note", "check": true}));
    }

    #[test]
    fn anything_else_stays_as_sent() {
        for arguments in [
            json!({"action": "{\"a\": 1}"}),
            json!({"either": "{\"a\": 1}"}),
            json!({"any": "{\"a\": 1}"}),
            json!({"unknown": "{\"a\": 1}"}),
            json!({"params": "not json"}),
            json!({"params": "[1]"}),
            json!({"params": "null"}),
            json!({"params": {"a": "{}"}}),
            json!("text"),
        ] {
            assert_eq!(after(arguments.clone()), (false, arguments));
        }
    }
}
