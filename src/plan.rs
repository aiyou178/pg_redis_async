//! Compile consumer data into a bounded command vocabulary. No user-supplied
//! text is ever interpolated into Lua or used as a Redis command name.
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::LazyLock;

#[derive(Serialize, Deserialize, Clone)]
pub struct Line {
    cmd: String,
    key: usize,
    arg: Option<usize>,
}
static LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^redis\.call\(\s*['\"](SET|DEL|PERSIST|PEXPIREAT)['\"]\s*,\s*KEYS\[([1-9][0-9]?)\]\s*(?:,\s*ARGV\[([1-9][0-9]?)\]\s*)?\)\s*;?$"#).unwrap()
});
pub fn script(text: &str) -> Result<Vec<Line>, ()> {
    let mut out = Vec::new();
    for line in text.lines().map(str::trim).filter(|x| !x.is_empty()) {
        let c = LINE.captures(line).ok_or(())?;
        let arg = c.get(3).map(|x| x.as_str().parse::<usize>().unwrap() - 1);
        if matches!(&c[1], "SET" | "PEXPIREAT") != arg.is_some() || out.len() >= 64 {
            return Err(());
        }
        out.push(Line {
            cmd: c[1].into(),
            key: c[2].parse::<usize>().unwrap() - 1,
            arg,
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
    },
    Delete {
        keys: Vec<String>,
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
    Absolute { unix_ms: i64 },
    Relative { ms: i64 },
}
pub struct Wire {
    pub keys: Vec<String>,
    pub body: String,
    pub noop: bool,
}
fn key_ok(k: &str, p: &[String]) -> bool {
    !k.is_empty()
        && k.len() <= 1024
        && !k.starts_with("__pg_redis_async:")
        && p.iter().any(|s| k.starts_with(s))
}
fn millis(n: i64) -> Result<String, ()> {
    if (1..=9_007_199_254_740_991).contains(&n) {
        Ok(n.to_string())
    } else {
        Err(())
    }
}
pub fn compile(v: Value, w: &Work) -> Result<Wire, ()> {
    let plan: Plan = serde_json::from_value(v).map_err(|_| ())?;
    if plan.operations.is_empty() != plan.noop || plan.operations.len() > 128 {
        return Err(());
    }
    let mut keys = Vec::<String>::new();
    let mut commands = Vec::<Vec<String>>::new();
    let mut emit = |cmd: &str, key: &str, mut tail: Vec<String>| -> Result<(), ()> {
        if !key_ok(key, &w.prefixes) || commands.len() >= 512 {
            return Err(());
        }
        keys.push(key.into());
        let mut c = vec![cmd.into(), (keys.len() + 1).to_string()];
        c.append(&mut tail);
        commands.push(c);
        Ok(())
    };
    for op in plan.operations {
        match op {
            Op::Delete { keys } => {
                if keys.is_empty() {
                    return Err(());
                }
                for k in keys {
                    emit("DEL", &k, vec![])?
                }
            }
            Op::Script {
                name,
                version,
                keys,
                args,
            } => {
                let s = w.scripts.get(&format!("{name}@{version}")).ok_or(())?;
                if keys.iter().any(|k| !key_ok(k, &s.prefixes))
                    || keys.len() > 99
                    || args.len() > 99
                {
                    return Err(());
                }
                for l in &s.compiled {
                    let mut a = vec![];
                    if let Some(i) = l.arg {
                        let val = args.get(i).ok_or(())?;
                        a.push(if l.cmd == "PEXPIREAT" {
                            millis(val.parse().map_err(|_| ())?)?
                        } else {
                            val.clone()
                        });
                    }
                    emit(&l.cmd, keys.get(l.key).ok_or(())?, a)?
                }
            }
            op => {
                let (c, k, v, e) = match op {
                    Op::Set { key, value, expiry } => ("SET", key, value, expiry),
                    Op::JsonSet { key, value, expiry } => {
                        ("JSON.SET", key, value.to_string(), expiry)
                    }
                    _ => unreachable!(),
                };
                let (mode, arg) = match e {
                    Expiry::None => ("none", String::new()),
                    Expiry::Absolute { unix_ms } => ("abs", millis(unix_ms)?),
                    Expiry::Relative { ms } => ("rel", millis(ms)?),
                };
                emit(c, &k, vec![v, mode.into(), arg])?;
            }
        }
    }
    let body = serde_json::to_string(&commands).map_err(|_| ())?;
    if body.len() + keys.iter().map(String::len).sum::<usize>() > 1024 * 1024 {
        return Err(());
    }
    Ok(Wire {
        keys,
        body,
        noop: plan.noop,
    })
}
