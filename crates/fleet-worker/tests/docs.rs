//! docs/configuration.md names every setting of worker.toml.

const DOC: &str = include_str!("../../../docs/configuration.md");

/// The fields of a struct, from its source: not every one is written out
/// when it is empty.
fn fields(source: &str, name: &str) -> Vec<String> {
    let start = format!("pub struct {name} {{");
    let body = source.split(&start).nth(1).expect("the struct is there");
    body.split("\n}")
        .next()
        .unwrap()
        .lines()
        .filter_map(|l| l.trim().strip_prefix("pub ")?.split_once(':'))
        .map(|(k, _)| k.to_string())
        .collect()
}

#[test]
fn every_setting_of_the_worker_is_in_the_reference() {
    let config = include_str!("../src/config.rs");
    let tasks = include_str!("../src/tasks.rs");
    let measure = include_str!("../src/tasks/measure.rs");
    let mut all = fields(config, "WorkerConfig");
    all.extend(fields(tasks, "RunnerConfig"));
    all.extend(fields(measure, "PerfHostCfg"));
    all.extend(fields(include_str!("../src/vm.rs"), "VmConfig"));
    assert!(all.len() > 50, "{all:?}");
    let missing: Vec<&String> = all
        .iter()
        .filter(|k| !DOC.contains(&format!("`{k}`")) && !DOC.contains(&format!("[runner.{k}")))
        .filter(|k| !["runner", "vm"].contains(&k.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "not in docs/configuration.md: {missing:?}"
    );
}
