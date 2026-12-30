mod driver;
mod normalize;
#[cfg(feature = "protobuf")]
mod protobuf;
mod rpc;
mod serialize;
mod server;
mod services;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use serde_json::{Value, json};

use crate::driver::ClientDriver;
use crate::normalize::{first_diff, json_eq, normalize_trace};
use crate::server::ScriptedServer;

const MAX_CONCURRENCY: usize = 8;

#[tokio::test(flavor = "multi_thread")]
async fn parity_scenarios() {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/parity");
    let scenarios_dir = base.join("scenarios");
    let golden_dir = base.join("golden");

    let scenario_stems = list_json_stems(&scenarios_dir);
    let golden_stems = list_json_stems(&golden_dir);
    assert!(!scenario_stems.is_empty(), "no parity scenarios found");

    let missing: Vec<_> = scenario_stems.difference(&golden_stems).collect();
    assert!(
        missing.is_empty(),
        "scenarios missing golden files: {missing:?}"
    );
    let orphans: Vec<_> = golden_stems.difference(&scenario_stems).collect();
    assert!(
        orphans.is_empty(),
        "golden files without scenarios: {orphans:?}"
    );

    let selected: Vec<String> = match std::env::var("DXLINK_PARITY_SCENARIO").ok() {
        Some(name) => {
            let stem = name.strip_suffix(".json").unwrap_or(&name);
            assert!(
                scenario_stems.contains(stem),
                "unknown DXLINK_PARITY_SCENARIO={name:?}"
            );
            vec![stem.to_owned()]
        }
        None => scenario_stems.into_iter().collect(),
    };
    let selected: Vec<String> = if cfg!(feature = "protobuf") {
        selected
    } else {
        selected
            .into_iter()
            .filter(|s| !s.starts_with("protobuf-"))
            .collect()
    };

    let mut failures: Vec<(String, String)> = stream::iter(selected)
        .map(|stem| {
            let s_path = scenarios_dir.join(format!("{stem}.json"));
            let g_path = golden_dir.join(format!("{stem}.json"));
            async move { (stem.clone(), run_one(&stem, &s_path, &g_path).await) }
        })
        .buffer_unordered(MAX_CONCURRENCY)
        .filter_map(|(name, res)| async move { res.err().map(|e| (name, e)) })
        .collect()
        .await;
    failures.sort_by(|a, b| a.0.cmp(&b.0));

    if !failures.is_empty() {
        let mut msg = format!("{} parity scenario(s) failed:\n", failures.len());
        for (name, err) in &failures {
            msg.push_str(&format!("\n--- FAIL {name} ---\n{err}\n"));
        }
        panic!("{msg}");
    }
}

fn list_json_stems(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", dir.display()))
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            (path.extension().and_then(|s| s.to_str()) == Some("json"))
                .then(|| path.file_stem().unwrap().to_str().unwrap().to_owned())
        })
        .collect()
}

async fn run_one(stem: &str, scenario_path: &Path, golden_path: &Path) -> Result<(), String> {
    let scenario: Value =
        serde_json::from_str(&fs::read_to_string(scenario_path).map_err(|e| e.to_string())?)
            .map_err(|e| format!("invalid scenario JSON: {e}"))?;
    let name = scenario
        .get("name")
        .and_then(Value::as_str)
        .ok_or("missing scenario name")?;
    if name != stem {
        return Err(format!("scenario name \"{name}\" != file stem \"{stem}\""));
    }
    let golden: Value =
        serde_json::from_str(&fs::read_to_string(golden_path).map_err(|e| e.to_string())?)
            .map_err(|e| format!("invalid golden JSON: {e}"))?;

    let keepalive = scenario
        .get("keepalive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let refuse = scenario
        .get("refuseConnections")
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let steps = scenario
        .get("steps")
        .and_then(Value::as_array)
        .ok_or("missing steps")?;

    let mut server = ScriptedServer::start(name.to_owned(), keepalive, refuse).await?;
    let mut driver = ClientDriver::new(scenario.get("config"), server.url().to_owned());

    let run_res = execute_steps(name, steps, &mut server, &mut driver).await;
    let client = driver.events();
    driver.destroy();
    let frames = server.destroy();
    run_res?;

    let actual = normalize_trace(json!({ "frames": frames, "client": client }));
    compare_trace(&scenario, &golden, &actual)
}

async fn execute_steps(
    name: &str,
    steps: &[Value],
    server: &mut ScriptedServer,
    driver: &mut ClientDriver,
) -> Result<(), String> {
    for (idx, step) in steps.iter().enumerate() {
        let obj = step
            .as_object()
            .ok_or_else(|| format!("[{name}] step {idx}: expected object"))?;
        if let Some(op) = obj.get("client") {
            driver.execute(op)?;
        } else if let Some(partial) = obj.get("expect") {
            server.expect_frame(partial, idx).await?;
        } else if let Some(frame) = obj.get("send") {
            server.send(frame, idx)?;
        } else if let Some(raw) = obj.get("sendRaw") {
            server.send_raw(raw.as_str().ok_or("sendRaw must be string")?, idx)?;
        } else if let Some(c) = obj.get("close") {
            server.close(
                c.get("code").and_then(Value::as_u64).map(|n| n as u16),
                c.get("reason").and_then(Value::as_str),
            );
        } else if obj.contains_key("terminate") {
            server.terminate();
        } else if obj.contains_key("expectConnection") {
            server.expect_connection(idx).await?;
        } else if obj.contains_key("expectClosed") {
            server.expect_closed(idx).await?;
        } else if let Some(ms) = obj.get("settle").and_then(Value::as_u64) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            server.delivery_barrier(idx).await?;
        } else if let Some(ms) = obj.get("idle").and_then(Value::as_u64) {
            server.idle(ms, idx).await?;
        } else {
            return Err(format!("[{name}] step {idx}: unknown step {step}"));
        }
    }
    Ok(())
}

fn compare_trace(scenario: &Value, golden: &Value, actual: &Value) -> Result<(), String> {
    let diffs = scenario.get("differences").and_then(Value::as_object);
    if let Some(d) = diffs
        && !d.contains_key("client")
        && !d.contains_key("frames")
    {
        return Err("stale differences: neither \"client\" nor \"frames\" specified".into());
    }
    for section in ["client", "frames"] {
        let gold = golden
            .get(section)
            .ok_or_else(|| format!("golden missing \"{section}\""))?;
        let expected = match diffs.and_then(|d| d.get(section)) {
            Some(diff) if json_eq(diff, gold) => {
                return Err(format!(
                    "stale difference: differences.{section} equals golden.{section}"
                ));
            }
            Some(diff) => diff,
            None => gold,
        };
        if let Some(msg) = first_diff(section, expected, actual.get(section).unwrap()) {
            return Err(msg);
        }
    }
    Ok(())
}
