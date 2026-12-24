//! `s3db-inspect compat`: [`s3db::compat`] from a shell.

use super::shared::printable;
use anyhow::{Context, Result, bail};
use s3db::compat::{ApplyOptions, CheckOptions, CheckReport, Step, StepOutcome, apply, check, config};
use s3db::{Backend, Cipher, Collection};
use std::sync::Arc;
use std::time::Duration;

pub async fn run(backend: &Arc<dyn Backend>, cipher: Option<Cipher>, operands: &[String]) -> Result<()> {
    let (command, flags) = operands.split_first().context("compat needs check, apply or config")?;
    match command.as_str() {
        "check" => {
            let collections = collections_in(flags)?;
            let options = CheckOptions::default()
                .with_sealed_formats(!flags.iter().any(|flag| flag == "--quick"))
                .with_collections(&collections);
            let report = check(backend.as_ref(), cipher.as_ref(), &options).await?;
            print_check(&report);
            Ok(())
        }
        "apply" => {
            let cipher = cipher.context("S3DB_PASSPHRASE is not set: compat apply needs the bucket's key")?;
            apply_steps(backend.as_ref(), &cipher, flags).await
        }
        other => bail!("unrecognized compat command {other:?}"),
    }
}

/// The value after `flag`, if it is there.
fn value_of<'a>(flags: &'a [String], flag: &str) -> Result<Option<&'a str>> {
    match flags.iter().position(|given| given == flag) {
        None => Ok(None),
        Some(at) => flags
            .get(at + 1)
            .map(|value| Some(value.as_str()))
            .with_context(|| format!("{flag} needs a value")),
    }
}

fn collections_in(flags: &[String]) -> Result<Vec<Collection>> {
    let prefixes = value_of(flags, "--collections")?;
    Ok(prefixes
        .into_iter()
        .flat_map(|prefixes| prefixes.split(','))
        .map(|prefix| Collection::new_owned(prefix.to_string()))
        .collect())
}

async fn apply_steps(backend: &dyn Backend, cipher: &Cipher, flags: &[String]) -> Result<()> {
    let collections = collections_in(flags)?;
    let mut options = ApplyOptions::default()
        .with_collections(&collections)
        .with_allow_delete(flags.iter().any(|flag| flag == "--delete"));
    if let Some(steps) = value_of(flags, "--steps")? {
        let steps = steps.split(',').map(str::parse).collect::<Result<Vec<Step>>>()?;
        options = options.with_steps(steps);
    }
    if let Some(seconds) = value_of(flags, "--max-age-secs")? {
        let seconds = seconds.parse().context("--max-age-secs takes a number of seconds")?;
        options = options.with_transaction_max_age(Duration::from_secs(seconds));
    }

    let report = apply(backend, cipher, &options).await?;
    for (step, outcome) in &report.steps {
        match outcome {
            StepOutcome::Done { changed } => println!("{:<22} done, {changed} changed", step.name()),
            StepOutcome::Refused { reason } => println!("{:<22} REFUSED: {}", step.name(), printable(reason)),
            StepOutcome::Failed { error } => println!("{:<22} FAILED: {}", step.name(), printable(error)),
            _ => println!("{:<22} {outcome:?}", step.name()),
        }
    }
    for left in &report.unmigrated {
        println!(
            "left by {}: {} ({})",
            left.step.name(),
            printable(&left.key),
            printable(&left.reason)
        );
    }
    if !report.is_complete() {
        bail!("not everything was brought up to date: run `compat check`, then this again");
    }
    Ok(())
}

fn print_check(report: &CheckReport) {
    let detection = &report.detection;
    println!("{} objects", detection.objects);
    if !detection.records_read {
        println!("(no S3DB_PASSPHRASE: records weren't opened)");
    }
    println!("\nwritten by:");
    for evidence in &detection.evidence {
        println!(
            "  {:<20} {:<18} {:>7}  {}",
            format!("{:?}", evidence.family),
            evidence.era.to_string(),
            evidence.count,
            evidence.mark
        );
    }
    match (detection.written_at_or_before(), detection.written_at_or_after()) {
        (Some(before), Some(after)) if detection.is_mixed() => {
            println!("  => several releases wrote here: one at or before {before}, one at or after {after}");
        }
        (Some(before), _) => println!("  => a release at or before {before} wrote here"),
        _ => println!("  => everything is in a format this release writes"),
    }
    if report.findings.is_empty() {
        println!("\nnothing to do");
        return;
    }
    println!("\nfindings:");
    for finding in &report.findings {
        let scope = if finding.scope.is_empty() {
            String::new()
        } else {
            format!(" in {}", printable(&finding.scope))
        };
        let step = finding
            .fixed_by
            .map(|step| format!(" [compat apply --steps {}]", step.name()))
            .unwrap_or_default();
        println!(
            "  {:?}: {:?}{scope}, {}{step}",
            finding.severity, finding.issue, finding.count
        );
        println!("      {}", finding.advice);
        for example in &finding.examples {
            println!("      - {}", printable(example));
        }
    }
}

/// `compat config`, which needs no bucket.
pub fn convert_config(path: &str) -> Result<()> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
    let mut tree: serde_json::Value = serde_json::from_str(&text).with_context(|| format!("parsing {path}"))?;
    let upgrade = config::upgrade_tree(&mut tree);
    println!("{}", serde_json::to_string_pretty(&tree)?);
    for change in &upgrade.changes {
        eprintln!("renamed {} to {} in {:?}", change.from, change.to, change.path);
    }
    for path in &upgrade.ambiguous {
        eprintln!("left {path}: rename it to ttl_ms by hand if it belongs to a CacheConfig");
    }
    for path in &upgrade.conflicts {
        eprintln!("left {path}: the section has the new key too, remove one");
    }
    for path in &upgrade.dropped_drivers {
        eprintln!("{path:?} names a driver that was dropped in v0.6.0");
    }
    Ok(())
}
