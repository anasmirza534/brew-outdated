use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde_json::Value;
use std::sync::mpsc::{self, Sender};
use std::{
    collections::VecDeque,
    env, fs,
    io::Write,
    process::{Command, ExitCode},
    sync::Mutex,
    thread,
    time::Instant,
};

fn main() -> ExitCode {
    let cmd_args = match parse_args() {
        Ok(cmd_args) => cmd_args,
        Err(err) => {
            eprintln!("{}", err);
            eprintln!();
            print_help(std::io::stderr());

            return ExitCode::FAILURE;
        }
    };

    if cmd_args.help {
        print_help(std::io::stdout());
        return ExitCode::SUCCESS;
    }

    if !cmd_args.no_update {
        println!("running `brew update`");

        let _stdout = match run_brew(&["update"]) {
            Ok(o) => o,
            Err(e) => {
                eprintln!("`brew update` failed: {}", e);
                return ExitCode::FAILURE;
            }
        };
    }

    let brew_args: &[&str] = if cmd_args.cask {
        &["list", "--cask"]
    } else {
        &["leaves"]
    };

    let stdout = match run_brew(brew_args) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("`{}` failed: {}", brew_args.join(" "), e);

            return ExitCode::FAILURE;
        }
    };

    let mut formula_names: Vec<String> = stdout
        .lines()
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .collect();

    formula_names.sort();

    let (formulae, job_log) = process_via_workers(
        formula_names,
        move |f| get_formula_versions(f.to_string(), cmd_args.cask),
        None,
    );

    if let Some(log_path) = cmd_args.log_path
        && let Err(e) = fs::write(log_path, serde_json::to_string_pretty(&job_log).unwrap())
    {
        eprintln!("failed to write job log: {}", e);
    }

    let mut need_update: Vec<Formula> = vec![];
    let mut up_to_date: Vec<Formula> = vec![];
    let mut unknowns: Vec<Formula> = vec![];

    for formula in formulae {
        match (&formula.installed, &formula.latest) {
            (None, _) => unknowns.push(formula),
            (Some(c), Some(l)) if c == l => up_to_date.push(formula),
            _ => need_update.push(formula),
        }
    }

    print_table("Need to update: ", need_update, false);

    print_table("Up to date: ", up_to_date, true);

    print_table("Unknowns: ", unknowns, true);

    ExitCode::SUCCESS
}

#[derive(Default)]
struct CmdArgs {
    help: bool,
    no_update: bool,
    cask: bool,
    log_path: Option<String>,
}

fn parse_args() -> Result<CmdArgs> {
    let mut cmd_args = CmdArgs::default();

    for arg in env::args().skip(1) {
        match arg.as_str() {
            "--help" => cmd_args.help = true,
            "--no-update" => cmd_args.no_update = true,
            "--cask" => cmd_args.cask = true,
            other => {
                if let Some(path) = other.strip_prefix("--log-path=") {
                    if path.is_empty() {
                        bail!("--log-path needs a value");
                    }
                    cmd_args.log_path = Some(path.into());
                } else {
                    bail!("unknown flag: {}", other);
                }
            }
        }
    }

    Ok(cmd_args)
}

fn run_brew(args: &[&str]) -> Result<String> {
    let output = Command::new("brew")
        .args(args)
        .output()
        .context("failed to run `brew`")?;

    if !output.status.success() {
        bail!("returns non zero exit code: {}", output.status);
    }

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();

    Ok(stdout)
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
enum WorkerEvent {
    Started {
        at_ms: u128,
    },
    JobRan {
        job: String,
        start_ms: u128,
        end_ms: u128,
    },
    Exited {
        at_ms: u128,
    },
}

#[derive(Serialize)]
struct JobLog {
    worker_id: usize,

    #[serde(flatten)]
    event: WorkerEvent,
}

fn process_via_workers(
    data: Vec<String>,
    get: impl Fn(&str) -> Formula + Sync,
    worker_num: Option<usize>,
) -> (Vec<Formula>, Vec<JobLog>) {
    let worker_count =
        worker_num.unwrap_or_else(|| thread::available_parallelism().map_or(4, |n| n.get()));

    let queue = Mutex::new(data.into_iter().enumerate().collect::<VecDeque<_>>());

    let (log_tx, log_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();

    thread::scope(|s| {
        for worker_id in 1..=worker_count {
            let log_result_tx = log_tx.clone();
            let result_tx = tx.clone();
            let (queue, get) = (&queue, &get);

            s.spawn(move || worker_loop(worker_id, queue, get, result_tx, log_result_tx));
        }
    });

    drop(log_tx);
    drop(tx);

    let job_log: Vec<_> = log_rx.into_iter().collect();

    let mut result: Vec<_> = rx.into_iter().collect();
    result.sort_by_key(|(idx, _)| *idx);

    (result.into_iter().map(|(_, f)| f).collect(), job_log)
}

fn worker_loop(
    worker_id: usize,
    queue: &Mutex<VecDeque<(usize, String)>>,
    get: &impl Fn(&str) -> Formula,
    result_tx: Sender<(usize, Formula)>,
    log_result_tx: Sender<JobLog>,
) {
    let start = Instant::now();

    log_result_tx
        .send(JobLog {
            worker_id,
            event: WorkerEvent::Started {
                at_ms: start.elapsed().as_millis(),
            },
        })
        .unwrap();

    loop {
        let Some((idx, val)) = queue
            .lock()
            .unwrap_or_else(|queue| queue.into_inner())
            .pop_front()
        else {
            break;
        };

        let job_start = start.elapsed().as_millis();

        result_tx.send((idx, get(&val))).unwrap();

        log_result_tx
            .send(JobLog {
                worker_id,
                event: WorkerEvent::JobRan {
                    job: val,
                    start_ms: job_start,
                    end_ms: start.elapsed().as_millis(),
                },
            })
            .unwrap();
    }

    log_result_tx
        .send(JobLog {
            worker_id,
            event: WorkerEvent::Exited {
                at_ms: start.elapsed().as_millis(),
            },
        })
        .unwrap();
}

fn print_help(mut out: impl Write) {
    let _ = writeln!(out, "brew-outdated: list outdated package from brew");
    let _ = writeln!(out, "version: {}", env!("CARGO_PKG_VERSION"));
    let _ = writeln!(out, "usage: brew-outdate [flags]");
    let _ = writeln!(out, "   flags:");
    let _ = writeln!(out, "      --no-update");
    let _ = writeln!(out, "      --cask");
    let _ = writeln!(out, "      --log-path=<path-to-file>");
    let _ = writeln!(out, "      --help");
}

fn max_width(formulae: &[Formula], get: impl Fn(&Formula) -> &str) -> usize {
    formulae.iter().map(|f| get(f).len()).max().unwrap_or(0)
}

fn terminal_width() -> Option<usize> {
    let env_cols = env::var("COLUMNS")
        .ok()
        .and_then(|c| c.parse::<usize>().ok());

    if let Some(w) = env_cols {
        return Some(w);
    }

    let tty = fs::File::open("/dev/tty").ok()?;
    let out = Command::new("stty").arg("size").stdin(tty).output().ok()?;

    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// Shorten long hex commit hashes (e.g. cask `1.2.3,<sha>`) to 7 chars like git.
fn shorten_hashes(version: &str) -> String {
    version
        .split(',')
        .map(|part| {
            if part.len() > 7 && part.chars().all(|c| c.is_ascii_hexdigit()) {
                &part[..7]
            } else {
                part
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

struct Widths {
    name: usize,
    installed: usize,
    latest: usize,
}

impl Widths {
    const PAD: usize = 2;
    const INSTALLED_GAP: usize = 1;
    const LATEST_GAP: usize = 3;
    const DIFF_GAP: usize = 3;

    fn new(fs: &[Formula]) -> Self {
        let col = |header: &str, get: fn(&Formula) -> &str| {
            max_width(fs, get).max(header.len()) + Self::PAD
        };
        Self {
            name: col("Name", |f| f.name.as_str()),
            installed: col("Installed", |f| f.installed.as_deref().unwrap_or("-")),
            latest: col("Latest", |f| f.latest.as_deref().unwrap_or("-")),
        }
    }

    /// Total printed row width; must match the layout used in `print_table`.
    fn total(&self, only_installed: bool) -> usize {
        let base = self.name + Self::INSTALLED_GAP + self.installed;
        if only_installed {
            base
        } else {
            base + Self::LATEST_GAP + self.latest + Self::DIFF_GAP + "Version Diff".len()
        }
    }
}

fn print_table(title: &str, mut formulae: Vec<Formula>, only_installed: bool) {
    if formulae.is_empty() {
        return;
    }

    if let Some(term) = terminal_width()
        && Widths::new(&formulae).total(only_installed) > term
    {
        for f in &mut formulae {
            f.installed = f.installed.as_deref().map(shorten_hashes);
            f.latest = f.latest.as_deref().map(shorten_hashes);
        }
    }

    let Widths {
        name: name_width,
        installed: installed_width,
        latest: latest_width,
    } = Widths::new(&formulae);

    println!("{}", title);
    println!();
    if only_installed {
        println!("{:<name_width$} {:<installed_width$}", "Name", "Installed");
    } else {
        println!(
            "{:<name_width$} {:<installed_width$}   {:<latest_width$}   Version Diff",
            "Name", "Installed", "Latest"
        );
    }

    for f in &formulae {
        if only_installed {
            println!(
                "{:<name_width$} {:<installed_width$}",
                f.name,
                f.installed.as_deref().unwrap_or("-"),
            );
        } else {
            println!(
                "{:<name_width$} {:<installed_width$}   {:<latest_width$}   {}",
                f.name,
                f.installed.as_deref().unwrap_or("-"),
                f.latest.as_deref().unwrap_or("-"),
                f.version_diff()
            );
        }
    }
    println!();
}

struct Formula {
    name: String,
    installed: Option<String>,
    latest: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VersionDiff {
    Missing,
    Unparsable,
    NoChange,
    Major,
    Minor,
    Patch,
    Build,
    Downgrade,
}

impl std::fmt::Display for VersionDiff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::Missing => "missing",
            Self::Unparsable => "unparsable",
            Self::NoChange => "no change",
            Self::Major => "major",
            Self::Minor => "minor",
            Self::Patch => "patch",
            Self::Build => "build",
            Self::Downgrade => "downgrade",
        };
        write!(f, "{s}")
    }
}

impl Formula {
    fn new(name: String, installed: Option<String>, latest: Option<String>) -> Self {
        Formula {
            name,
            installed,
            latest,
        }
    }

    fn unknown(name: String) -> Self {
        Self::new(name, None, None)
    }

    /// Classifies the change between the installed and latest version.
    fn version_diff(&self) -> VersionDiff {
        let (Some(old), Some(new)) = (&self.installed, &self.latest) else {
            return VersionDiff::Missing;
        };

        let (Some((a, a_rev)), Some((b, b_rev))) =
            (parse_version_numbers(old), parse_version_numbers(new))
        else {
            return VersionDiff::Unparsable;
        };

        for i in 0..a.len().max(b.len()) {
            let x = a.get(i).copied().unwrap_or(0);
            let y = b.get(i).copied().unwrap_or(0);
            if x != y {
                if x > y {
                    return VersionDiff::Downgrade;
                }

                return match i {
                    0 => VersionDiff::Major,
                    1 => VersionDiff::Minor,
                    2 => VersionDiff::Patch,
                    _ => VersionDiff::Build, // 4th+ segment: revision/build number
                };
            }
        }

        // Homebrew revision (`_N` suffix) only breaks ties between equal versions
        if a_rev != b_rev {
            return if a_rev > b_rev {
                VersionDiff::Downgrade
            } else {
                VersionDiff::Build
            };
        }

        // Numbers equal but raw strings differ (e.g. only the hash/build after the comma changed)
        if version_build_id(old) == version_build_id(new) {
            VersionDiff::NoChange
        } else {
            VersionDiff::Build
        }
    }
}

/// Returns the build identifier that follows the first comma in a version
/// string, trimmed (e.g. `"3.23.12,2d29876d"` -> `Some("2d29876d")`).
///
/// Returns `None` when there is no comma (e.g. `"157.0"`).
fn version_build_id(v: &str) -> Option<&str> {
    v.split_once(',').map(|(_, m)| m.trim())
}

/// Parses the numeric part of a version string into its segments and its
/// Homebrew revision (e.g. `"v9.4.1_2,44384"` -> `Some(([9, 4, 1], 2))`).
///
/// Ignores anything after the first comma, strips a leading `v`, splits a
/// trailing `_N` revision (0 if absent), and splits the rest on `.` and `-`.
/// Returns `None` if any segment is not a plain number (e.g. `"1.2.3-beta"`).
fn parse_version_numbers(v: &str) -> Option<(Vec<u64>, u64)> {
    let v = v.split(',').next()?.trim().trim_start_matches('v');
    let (base, rev) = match v.split_once('_') {
        Some((b, r)) => (b, r.parse().ok()?),
        None => (v, 0),
    };
    let nums = base
        .split(['.', '-'])
        .map(|p| p.parse().ok())
        .collect::<Option<Vec<u64>>>()?;

    Some((nums, rev))
}

fn fetch_versions(name: &str, is_cask: bool) -> Result<(Option<String>, Option<String>)> {
    let mut args = vec!["info", "--json=v2"];
    if is_cask {
        args.push("--cask");
    }
    args.push(name);

    let json: Value = serde_json::from_str(&run_brew(&args)?).context("invalid json")?;

    let (inst, latest) = if is_cask {
        ("/casks/0/installed", "/casks/0/version")
    } else {
        (
            "/formulae/0/installed/0/version",
            "/formulae/0/versions/stable",
        )
    };

    let get = |p| json.pointer(p).and_then(Value::as_str).map(String::from);

    Ok((get(inst), get(latest)))
}

fn get_formula_versions(name: String, is_cask: bool) -> Formula {
    match fetch_versions(&name, is_cask) {
        Ok((i, l)) => Formula::new(name, i, l),
        Err(e) => {
            eprintln!("{}: {:#}", name, e);
            Formula::unknown(name)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;
    use std::time::Duration;

    fn get_formula_mock(formulae: String) -> Formula {
        let wait_mili: u32 = rand::thread_rng().gen_range(200..1500);

        println!("Processing: {}\t\twait: {:<5} mili", formulae, wait_mili);

        thread::sleep(Duration::from_millis(wait_mili as u64));

        let prob = rand::random::<f64>();
        if prob <= 0.1 {
            return Formula {
                name: formulae,
                installed: None,
                latest: None,
            };
        }

        if (0.1..=0.75).contains(&prob) {
            return Formula {
                name: formulae,
                installed: Some("1.0.3".to_string()),
                latest: Some("1.0.3".to_string()),
            };
        }

        Formula {
            name: formulae,
            installed: Some("2.5.3".to_string()),
            latest: Some("2.8.11".to_string()),
        }
    }

    #[test]
    fn test_process_via_workers() {
        let vals: Vec<String> = (1..=18).map(|n| n.to_string()).collect();

        let (result, _log_result) =
            process_via_workers(vals.clone(), |f| get_formula_mock(f.to_string()), None);

        assert_eq!(vals.len(), result.len());

        assert!(result.iter().map(|f| &f.name).eq(vals.iter()));
    }

    fn diff(a: &str, b: &str) -> VersionDiff {
        Formula {
            name: "test".into(),
            installed: Some(a.into()),
            latest: Some(b.into()),
        }
        .version_diff()
    }

    #[test]
    fn classifies() {
        assert_eq!(diff("157.0", "157.0.1"), VersionDiff::Patch);
        assert_eq!(diff("8.1_1", "9.0.2"), VersionDiff::Major);
        assert_eq!(diff("7.1.2-27", "7.1.2-32"), VersionDiff::Build);
        assert_eq!(diff("1.0", "1.0.0"), VersionDiff::NoChange);
        assert_eq!(diff("3.23.12,abc", "3.23.12,def"), VersionDiff::Build);
        assert_eq!(diff("1.2.3-beta", "1.2.3"), VersionDiff::Unparsable);
        assert_eq!(diff("1.2.3_1", "1.2.3"), VersionDiff::Downgrade);
        assert_eq!(diff("1.2.3", "1.2.3_1"), VersionDiff::Build);
        assert_eq!(diff("1.2.3_1", "1.2.3_1"), VersionDiff::NoChange);
        assert_eq!(diff("1.2.3", "1.3.0"), VersionDiff::Minor);
        assert_eq!(diff("2.0", "1.9"), VersionDiff::Downgrade);
    }

    #[test]
    fn shorten_hashes_truncates_long_hex() {
        assert_eq!(shorten_hashes("1.2.3,abcdef1234567890"), "1.2.3,abcdef1");
    }

    #[test]
    fn shorten_hashes_truncates_every_hash_part() {
        assert_eq!(shorten_hashes("abcdef1234,1234567890ab"), "abcdef1,1234567");
    }

    #[test]
    fn shorten_hashes_keeps_short_or_non_hex_parts() {
        // exactly 7 chars: not shortened
        assert_eq!(shorten_hashes("1.2.3,abc1234"), "1.2.3,abc1234");
        // long but not hex
        assert_eq!(shorten_hashes("1.2.3,ghijklmnop"), "1.2.3,ghijklmnop");
        // no comma
        assert_eq!(shorten_hashes("157.0"), "157.0");
    }

    #[test]
    fn parse_version_numbers_plain() {
        assert_eq!(parse_version_numbers("1.2.3"), Some((vec![1, 2, 3], 0)));
        assert_eq!(
            parse_version_numbers("7.1.2-27"),
            Some((vec![7, 1, 2, 27], 0))
        );
    }

    #[test]
    fn parse_version_numbers_handles_prefix_revision_and_build() {
        assert_eq!(
            parse_version_numbers("v9.4.1_2,44384"),
            Some((vec![9, 4, 1], 2))
        );
        assert_eq!(parse_version_numbers(" v1.0 "), Some((vec![1, 0], 0)));
        assert_eq!(
            parse_version_numbers("3.23.12,abc"),
            Some((vec![3, 23, 12], 0))
        );
    }

    #[test]
    fn parse_version_numbers_rejects_non_numeric() {
        assert_eq!(parse_version_numbers("1.2.3-beta"), None);
        assert_eq!(parse_version_numbers("1.2.3_x"), None);
        assert_eq!(parse_version_numbers(""), None);
    }
}
