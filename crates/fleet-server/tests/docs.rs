//! docs/configuration.md names every setting of server.toml.

use fleet_server::config::ServerConfig;
use serde_json::Value;

const DOC: &str = include_str!("../../../docs/configuration.md");
const EXAMPLE: &str = include_str!("../../../deploy/server.example.toml");

/// Tables whose keys are names somebody chooses.
const FREE: &[&str] = &["kinds"];

fn keys(v: &Value, at: &str, out: &mut Vec<String>) {
    match v {
        Value::Object(m) => {
            for (k, v) in m {
                let path = format!("{at}.{k}");
                if !FREE.contains(&k.as_str()) {
                    keys(v, &path, out);
                }
                out.push(path);
            }
        }
        Value::Array(a) => a.iter().for_each(|v| keys(v, at, out)),
        _ => {}
    }
}

#[test]
fn every_setting_of_the_server_is_in_the_reference() {
    // The example has entries of all lists; optional settings are null.
    let mut cfg = ServerConfig::from_toml(EXAMPLE).expect("the example is valid");
    cfg.admission.build_seeds = serde_json::from_value(serde_json::json!([
        {"machine": "pi1", "kind": "warm", "seconds": 400.0}
    ]))
    .unwrap();
    let mut all = Vec::new();
    keys(&serde_json::to_value(&cfg).unwrap(), "", &mut all);
    assert!(all.len() > 100, "{all:?}");
    let missing: Vec<&String> = all
        .iter()
        .filter(|p| {
            let k = p.rsplit('.').next().unwrap();
            // `key`, [key], or a word of a `{list, of, keys}`.
            !["`", "[", "{", " "].iter().any(|a| {
                ["`", "]", "}", ",", "."]
                    .iter()
                    .any(|z| DOC.contains(&format!("{a}{k}{z}")))
            }) && !DOC.contains(&format!(".{k}]"))
        })
        .collect();
    assert!(
        missing.is_empty(),
        "not in docs/configuration.md: {missing:?}"
    );
}
