//! Arguments a model quoted. Some models, through some APIs, send an object or an array nested in
//! a tool's arguments as a string of JSON: `"params": "{\"kind\": …}"`. They do it again on every
//! retry, so the schema's refusal never helps them. Where the schema takes only an object or an
//! array, and the string is exactly that, there's one thing it can mean.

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
