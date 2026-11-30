//! Bounded, data-only plans. Flat RESP arguments avoid JSON decoding in Redis.
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    sync::LazyLock,
};
#[derive(Serialize, Deserialize, Clone)]
pub struct Line {
    cmd: String,
    key: usize,
    #[serde(default)]
    arg: Option<usize>,
    #[serde(default)]
    args: Vec<usize>,
}
static LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^redis\.call\(\s*['\"](SET|DEL|UNLINK|PERSIST|PEXPIREAT|PEXPIRE|HSET|HDEL)['\"]\s*,\s*KEYS\[([1-9][0-9]?)\]((?:\s*,\s*ARGV\[[1-9][0-9]?\])*)\s*\)\s*;?$"#).unwrap()
});
static ARG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"ARGV\[([1-9][0-9]?)\]").unwrap());
pub fn script(text: &str) -> Result<Vec<Line>, ()> {
    let mut out = vec![];
    for l in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let c = LINE.captures(l).ok_or(())?;
        let args: Vec<usize> = ARG
            .captures_iter(&c[3])
            .map(|a| a[1].parse::<usize>().unwrap() - 1)
            .collect();
        let valid = match &c[1] {
            "DEL" | "UNLINK" | "PERSIST" => args.is_empty(),
            "HSET" => !args.is_empty() && args.len().is_multiple_of(2),
            "HDEL" => !args.is_empty(),
            _ => args.len() == 1,
        };
        if !valid || out.len() >= 64 {
            return Err(());
        }
        out.push(Line {
            cmd: c[1].into(),
            key: c[2].parse::<usize>().unwrap() - 1,
            arg: None,
            args,
        });
    }
    if out.is_empty() {
        return Err(());
    }
    Ok(out)
}
#[derive(Deserialize)]
pub struct Registered {
    compiled: Vec<Line>,
    prefixes: Vec<String>,
}
#[derive(Deserialize)]
pub struct Work {
    pub ids: Vec<i64>,
    pub prefixes: Vec<String>,
    pub caps: Vec<String>,
    pub scripts: BTreeMap<String, Registered>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    operations: Vec<Op>,
    #[serde(default)]
    noop: bool,
    #[serde(default)]
    min_version: Option<Version>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    key: String,
    value: String,
}
fn root() -> String {
    "$".into()
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Op {
    Set {
        key: String,
        value: String,
        expiry: Expiry,
    },
    JsonSet {
        key: String,
        value: Value,
        expiry: Expiry,
        #[serde(default = "root")]
        path: String,
    },
    JsonDel {
        key: String,
        #[serde(default = "root")]
        path: String,
    },
    Delete {
        keys: Vec<String>,
    },
    Unlink {
        keys: Vec<String>,
    },
    Hset {
        key: String,
        fields: BTreeMap<String, String>,
    },
    Hdel {
        key: String,
        fields: Vec<String>,
    },
    Sadd {
        key: String,
        members: Vec<String>,
    },
    Srem {
        key: String,
        members: Vec<String>,
    },
    Zadd {
        key: String,
        members: BTreeMap<String, f64>,
    },
    Zrem {
        key: String,
        members: Vec<String>,
    },
    Script {
        name: String,
        version: String,
        keys: Vec<String>,
        args: Vec<String>,
    },
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Expiry {
    None,
    Keep,
    Persist,
    Absolute { unix_ms: i64 },
    Relative { ms: i64 },
}
#[derive(Clone, Debug)]
pub struct Wire {
    pub keys: Vec<String>,
    pub args: Vec<String>,
    pub noop: bool,
    pub bytes: usize,
}
fn key_ok(k: &str, p: &[String]) -> bool {
    !k.is_empty()
        && k.len() <= 1024
        && !k.starts_with("__pg_redis_async:")
        && p.iter().any(|s| k.starts_with(s))
}
fn millis(n: i64) -> Result<String, &'static str> {
    if (1..=9_007_199_254_740_991).contains(&n) {
        Ok(n.to_string())
    } else {
        Err("plan_schema_invalid")
    }
}
fn bulk(n: usize) -> usize {
    n + n.to_string().len() + 5
}
struct Builder<'a> {
    w: Wire,
    indices: HashMap<String, usize>,
    prefixes: &'a [String],
    ops: usize,
}
impl Builder<'_> {
    fn key(&mut self, k: &str) -> Result<usize, &'static str> {
        if !key_ok(k, self.prefixes) {
            return Err("plan_prefix_forbidden");
        }
        if let Some(i) = self.indices.get(k) {
            return Ok(*i);
        }
        let i = self.w.keys.len() + 2;
        self.w.bytes += bulk(k.len());
        self.w.keys.push(k.into());
        self.indices.insert(k.into(), i);
        Ok(i)
    }
    fn emit(&mut self, cmd: &str, k: &str, tail: Vec<String>) -> Result<(), &'static str> {
        if tail.len() > 512 || tail.iter().any(|x| x.len() > 256 * 1024) || self.ops >= 512 {
            return Err("plan_limit_exceeded");
        }
        let i = self.key(k)?;
        let mut c = vec![cmd.into(), i.to_string(), tail.len().to_string()];
        c.extend(tail);
        self.w.bytes += c.iter().map(|s| bulk(s.len())).sum::<usize>();
        if self.w.bytes > 1024 * 1024 - 2048 {
            return Err("plan_limit_exceeded");
        }
        self.w.args.extend(c);
        self.ops += 1;
        Ok(())
    }
    fn expiry(&mut self, k: &str, e: Expiry) -> Result<(), &'static str> {
        match e {
            Expiry::None | Expiry::Persist => self.emit("PERSIST", k, vec![]),
            Expiry::Keep => Ok(()),
            Expiry::Absolute { unix_ms } => self.emit("PEXPIREAT", k, vec![millis(unix_ms)?]),
            Expiry::Relative { ms } => self.emit("PEXPIRE", k, vec![millis(ms)?]),
        }
    }
}
pub fn compile(v: Value, w: &Work) -> Result<Wire, &'static str> {
    if w.ids.len() > 1024 {
        return Err("plan_limit_exceeded");
    }
    let p: Plan = serde_json::from_value(v).map_err(|_| "plan_schema_invalid")?;
    if (p.noop && p.min_version.is_some()) || p.operations.is_empty() != p.noop {
        return Err("plan_schema_invalid");
    }
    if p.operations.len() > 128 {
        return Err("plan_limit_exceeded");
    }
    let mut b = Builder {
        w: Wire {
            keys: vec![],
            args: vec![String::new(), String::new(), String::new()],
            noop: p.noop,
            bytes: 2048,
        },
        indices: HashMap::new(),
        prefixes: &w.prefixes,
        ops: 0,
    };
    if let Some(v) = p.min_version {
        // Decimal string comparison in Lua avoids loss above IEEE-754's 53-bit range.
        if v.value.is_empty() || v.value.len() > 40 || !v.value.bytes().all(|v| v.is_ascii_digit())
        {
            return Err("plan_schema_invalid");
        }
        let version_index = b.key(&v.key)?;
        b.w.args[1] = version_index.to_string();
        b.w.args[2] = v.value.trim_start_matches('0').to_owned();
        if b.w.args[2].is_empty() {
            b.w.args[2] = "0".into();
        }
    }
    for op in p.operations {
        match op {
            Op::Set { key, value, expiry } => {
                match expiry {
                    Expiry::None | Expiry::Persist => b.emit("SET", &key, vec![value])?,
                    Expiry::Keep => b.emit("SET", &key, vec![value, "KEEPTTL".into()])?,
                    Expiry::Absolute { unix_ms } => {
                        let at = millis(unix_ms)?;
                        b.emit("SET", &key, vec![value])?;
                        b.emit("PEXPIREAT", &key, vec![at])?;
                    }
                    Expiry::Relative { ms } => {
                        b.emit("SET", &key, vec![value, "PX".into(), millis(ms)?])?;
                    }
                };
            }
            Op::JsonSet {
                key,
                value,
                expiry,
                path,
            } => {
                if path.is_empty() {
                    return Err("plan_schema_invalid");
                }
                let subpath = path != "$";
                b.emit("JSON.SET", &key, vec![path, value.to_string()])?;
                if !(subpath && matches!(expiry, Expiry::None)) {
                    b.expiry(&key, expiry)?;
                }
            }
            Op::JsonDel { key, path } => b.emit("JSON.DEL", &key, vec![path])?,
            Op::Delete { keys } => {
                if keys.is_empty() {
                    return Err("plan_schema_invalid");
                }
                for k in keys {
                    b.emit("DEL", &k, vec![])?;
                }
            }
            Op::Unlink { keys } => {
                if keys.is_empty() {
                    return Err("plan_schema_invalid");
                }
                for k in keys {
                    b.emit("UNLINK", &k, vec![])?;
                }
            }
            Op::Hset { key, fields } => {
                if fields.is_empty() {
                    return Err("plan_schema_invalid");
                }
                b.emit(
                    "HSET",
                    &key,
                    fields.into_iter().flat_map(|(a, b)| [a, b]).collect(),
                )?;
            }
            Op::Hdel { key, fields } => {
                if fields.is_empty() {
                    return Err("plan_schema_invalid");
                }
                b.emit("HDEL", &key, fields)?;
            }
            Op::Sadd { key, members } => {
                if members.is_empty() {
                    return Err("plan_schema_invalid");
                }
                b.emit("SADD", &key, members)?;
            }
            Op::Srem { key, members } => {
                if members.is_empty() {
                    return Err("plan_schema_invalid");
                }
                b.emit("SREM", &key, members)?;
            }
            Op::Zrem { key, members } => {
                if members.is_empty() {
                    return Err("plan_schema_invalid");
                }
                b.emit("ZREM", &key, members)?;
            }
            Op::Zadd { key, members } => {
                if members.is_empty() || members.values().any(|v| !v.is_finite()) {
                    return Err("plan_schema_invalid");
                }
                b.emit(
                    "ZADD",
                    &key,
                    members
                        .into_iter()
                        .flat_map(|(m, s)| [s.to_string(), m])
                        .collect(),
                )?;
            }
            Op::Script {
                name,
                version,
                keys,
                args,
            } => {
                let s = w
                    .scripts
                    .get(&format!("{name}@{version}"))
                    .ok_or("script_not_allowed")?;
                if keys.len() > 99 || args.len() > 99 {
                    return Err("plan_limit_exceeded");
                }
                if keys.iter().any(|k| !key_ok(k, &s.prefixes)) {
                    return Err("plan_prefix_forbidden");
                }
                for l in &s.compiled {
                    let indices = if l.args.is_empty() {
                        l.arg.into_iter().collect()
                    } else {
                        l.args.clone()
                    };
                    let mut a = vec![];
                    for i in indices {
                        let v = args.get(i).ok_or("plan_schema_invalid")?;
                        a.push(if matches!(l.cmd.as_str(), "PEXPIRE" | "PEXPIREAT") {
                            millis(v.parse().map_err(|_| "plan_schema_invalid")?)?
                        } else {
                            v.clone()
                        });
                    }
                    b.emit(&l.cmd, keys.get(l.key).ok_or("plan_schema_invalid")?, a)?;
                }
            }
        }
    }
    b.w.args[0] = b.ops.to_string();
    Ok(b.w)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn context() -> Work {
        serde_json::from_value(
            serde_json::json!({"ids":[1],"prefixes":["demo:"],"caps":[],"scripts":{}}),
        )
        .unwrap()
    }
    #[test]
    fn flat_wire_deduplicates_and_compacts_expiry() {
        let w=compile(serde_json::json!({"operations":[{"kind":"set","key":"demo:a","value":"v","expiry":{"kind":"relative","ms":123}},{"kind":"hset","key":"demo:b","fields":{"field":"value"}},{"kind":"delete","keys":["demo:a"]}]}),&context()).unwrap();
        assert_eq!(w.keys, vec!["demo:a", "demo:b"]);
        assert!(w.args.iter().any(|x| x == "PX"));
        assert!(!w.args.iter().any(|x| x == "PEXPIRE"));
    }
    #[test]
    fn diagnostics_and_version_guard() {
        assert_eq!(
            compile(
                serde_json::json!({"operations":[{"kind":"delete","keys":["other:a"]}]}),
                &context()
            )
            .unwrap_err(),
            "plan_prefix_forbidden"
        );
        let w=compile(serde_json::json!({"min_version":{"key":"demo:version","value":"10000000000000000001"},"operations":[{"kind":"unlink","keys":["demo:a"]}]}),&context()).unwrap();
        assert_eq!(w.args[2], "10000000000000000001");
        assert_eq!(w.keys.len(), 2);
        assert!(script("redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])").is_ok());
        assert!(script("redis.call('EVAL', KEYS[1], ARGV[1])").is_err());
    }
    #[test]
    fn command_argument_limits_match_lua() {
        let fields: BTreeMap<String, String> =
            (0..257).map(|i| (i.to_string(), "v".into())).collect();
        assert_eq!(
            compile(
                serde_json::json!({"operations":[{"kind":"hset","key":"demo:h","fields":fields}]}),
                &context()
            )
            .unwrap_err(),
            "plan_limit_exceeded"
        );
        let members: Vec<_> = (0..513).map(|i| i.to_string()).collect();
        assert_eq!(compile(serde_json::json!({"operations":[{"kind":"sadd","key":"demo:s","members":members}]}),&context()).unwrap_err(),"plan_limit_exceeded");
    }
    #[test]
    fn expiry_uses_redis_60_commands_and_preserves_json_subpath_ttl() {
        let absolute=compile(serde_json::json!({"operations":[{"kind":"set","key":"demo:a","value":"v","expiry":{"kind":"absolute","unix_ms":1234}}]}),&context()).unwrap();
        assert!(absolute.args.iter().any(|v| v == "PEXPIREAT"));
        assert!(!absolute.args.iter().any(|v| v == "PXAT"));
        for kind in ["none", "keep"] {
            let json=compile(serde_json::json!({"operations":[{"kind":"json_set","key":"demo:j","path":"$.a","value":1,"expiry":{"kind":kind}}]}),&context()).unwrap();
            assert!(!json.args.iter().any(|v| v == "PERSIST"));
        }
        let persist=compile(serde_json::json!({"operations":[{"kind":"json_set","key":"demo:j","path":"$.a","value":1,"expiry":{"kind":"persist"}}]}),&context()).unwrap();
        assert!(persist.args.iter().any(|v| v == "PERSIST"));
    }
}
