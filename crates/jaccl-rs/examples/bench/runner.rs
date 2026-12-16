//! Launch matching ranks over SSH and retain raw samples on rank 0.

use std::env;
use std::fs::{self, File};
use std::io::Write as _;
use std::net::{Ipv4Addr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use jaccl_rs::Config;
use serde_json::json;

use super::{RUNS, Result, SIZES, SMALL, WARMUP, report, trials};

const OPTIONS: [&str; 4] = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=8"];
const USAGE: &str = "bench <mesh|ring> PEER LOCAL_IP --a LOCAL PEER [--b LOCAL PEER]
      [--baseline BINARY] [--cpp JACCL_BINARY] [--ffi FFI_BINARY]
      [--mlx LOCAL_PYTHON PEER_PYTHON (mesh only)]
bench <summarize|distribution|ranks> DIRECTORY
bench (no arguments) uses the JACCL environment on each rank";

/// Prepare a non-interactive command on rank 1.
fn ssh(peer: &str) -> Command {
    let mut command = Command::new("ssh");
    command.args(OPTIONS).arg("--").arg(peer);
    command
}

/// Require a successful exit from a benchmark or transfer command.
fn check(command: &mut Command) -> Result<()> {
    let status = command.status()?;
    if !status.success() {
        return Err(format!("{command:?} exited with {status}").into());
    }
    Ok(())
}

/// Executable or MLX script and the interpreters to use on the two Macs.
struct Build<'a> {
    /// Identifier used in the sample filenames.
    name: &'static str,
    /// Local file copied to the remote host.
    path: PathBuf,
    /// Python on rank 0 and rank 1 for the MLX comparison.
    python: Option<(&'a str, &'a str)>,
}

impl Build<'_> {
    /// Resolve an executable comparison arm, using a distinct sample label.
    fn binary(flag: &str, path: &str) -> Result<Self> {
        let name = match flag {
            "--cpp" => "cpp",
            "--ffi" => "ffi",
            "--baseline" => "baseline",
            _ => return Err(USAGE.into()),
        };
        Ok(Self {
            name,
            path: fs::canonicalize(path)?,
            python: None,
        })
    }
}

/// Pass the Rust trial schedule and the rank's local cables to the native C++ driver.
fn cpp_args(devices: &str, rank: usize) -> Result<Vec<String>> {
    let matrix = Config::parse_devices(devices)?;
    let mut args = vec![WARMUP.to_string(), trials(0).to_string()];
    for kib in SIZES {
        args.extend([kib.to_string(), trials(kib).to_string()]);
    }
    args.push("--".into());
    args.extend_from_slice(&matrix[rank][1 - rank]);
    Ok(args)
}

/// Run a pair with the same connectivity matrix and coordinator.
fn run_pair(
    peer: &str,
    ip: Ipv4Addr,
    mode: &str,
    devices: &str,
    build: &Build<'_>,
    remote: &str,
    prefix: &Path,
) -> Result<()> {
    let coordinator = TcpListener::bind((ip, 0))?.local_addr()?.to_string();
    let output = |rank| File::create(format!("{}-{rank}.txt", prefix.display()));
    let mut rank1 = ssh(peer);
    // SSH passes its command through the peer's login shell.
    let quote = |name: &str| format!("'{}'", name.replace('\'', "'\\''"));
    let mut rank0 = if let Some((local, other)) = build.python {
        rank1.arg(quote(other));
        let mut command = Command::new(local);
        command.arg(&build.path);
        command
    } else {
        Command::new(&build.path)
    };
    // A regular Rust binary must reject an FFI job instead of measuring itself.
    let prefixed;
    let mode = match build.name {
        "ffi" => {
            prefixed = format!("ffi-{mode}");
            &prefixed
        }
        "cpp" if cfg!(jaccl_bench_batch) => {
            prefixed = format!("batch-{mode}");
            &prefixed
        }
        _ => mode,
    };
    rank0.args([mode, "0", &coordinator]);
    rank1
        .arg(format!("{remote}/{}", build.name))
        .args([mode, "1", &coordinator]);
    if build.name == "cpp" {
        rank0.args(cpp_args(devices, 0)?);
        rank1.args(cpp_args(devices, 1)?.iter().map(|arg| quote(arg)));
    } else {
        rank0.arg(devices);
        rank1.arg(quote(devices));
    }
    rank1.stdout(output(1)?);
    let mut rank0 = rank0.stdout(output(0)?).spawn()?;
    let result = check(&mut rank1);
    if result.is_err() {
        let _ = rank0.kill();
    }
    let status = rank0.wait()?;
    result?;
    if !status.success() {
        return Err(format!("rank 0 exited with {status}").into());
    }
    Ok(())
}

/// Allocate the temporary peer directory shared by all runs.
fn peer_directory(peer: &str) -> Result<String> {
    let temp = ssh(peer)
        .arg("mktemp -d /tmp/jaccl-bench.XXXXXXXX")
        .output()?;
    let remote = str::from_utf8(&temp.stdout)?.trim();
    if !temp.status.success()
        || !remote
            .strip_prefix("/tmp/jaccl-bench.")
            .is_some_and(|suffix| {
                suffix.len() == 8 && suffix.bytes().all(|c| c.is_ascii_alphanumeric())
            })
    {
        return Err(format!(
            "could not create peer directory: {}",
            String::from_utf8_lossy(&temp.stderr)
        )
        .into());
    }
    Ok(remote.to_owned())
}

/// Copy each build once, rotate cable order and alternate the first build each run.
pub fn run(args: &[String]) -> Result<()> {
    if args == ["--help"] {
        println!("{USAGE}");
        return Ok(());
    }
    let [mode, peer, ip, flags @ ..] = args else {
        return Err(USAGE.into());
    };
    if mode != "mesh" && mode != "ring" {
        return Err(USAGE.into());
    }
    let ip = ip.parse()?;
    let mut options = flags;
    let (mut a, mut b) = (None, None);
    let mut builds = Vec::new();
    while !options.is_empty() {
        options = match options {
            [flag, local, other, rest @ ..] if flag == "--a" || flag == "--b" => {
                let link = if flag == "--a" { &mut a } else { &mut b };
                *link = Some((local.as_str(), other.as_str()));
                rest
            }
            [flag, local, other, rest @ ..] if flag == "--mlx" && mode == "mesh" && !SMALL => {
                builds.push(Build {
                    name: "mlx",
                    path: Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/bench/mlx_bench.py"),
                    python: Some((local, other)),
                });
                rest
            }
            [flag, path, rest @ ..] => {
                builds.push(Build::binary(flag, path)?);
                rest
            }
            _ => return Err(USAGE.into()),
        };
    }
    for (index, build) in builds.iter().enumerate() {
        if builds[..index].iter().any(|arm| arm.name == build.name) {
            return Err(format!("duplicate {} arm", build.name).into());
        }
    }
    let (local, other) = a.ok_or(USAGE)?;
    let mut cases = vec![("A", json!([[null, local], [other, null]]).to_string())];
    if let Some((local_b, other_b)) = b {
        cases.push(("B", json!([[null, local_b], [other_b, null]]).to_string()));
        cases.push((
            "split",
            json!([[null, [local, local_b]], [[other, other_b], null]]).to_string(),
        ));
    }
    builds.push(Build {
        name: "candidate",
        path: env::current_exe()?,
        python: None,
    });

    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let dir = Path::new("target").join(format!("{mode}-{timestamp}"));
    fs::create_dir_all("target")?;
    fs::create_dir(&dir)?;
    eprintln!("Raw timings in {}", dir.display());

    let mut plan = File::create(dir.join("plan.txt"))?;
    for (case, _) in &cases {
        for build in &builds {
            writeln!(plan, "{case} {}", build.name)?;
        }
    }

    let remote = peer_directory(peer)?;
    let result = (|| -> Result<()> {
        for build in &builds {
            check(
                Command::new("scp")
                    .args(OPTIONS)
                    .arg("--")
                    .arg(&build.path)
                    .arg(format!("{peer}:{remote}/{}", build.name)),
            )?;
        }
        for run in 0..RUNS {
            for (case, devices) in &cases {
                for build in &builds {
                    let prefix = dir.join(format!("{run}-{case}-{}", build.name));
                    run_pair(peer, ip, mode, devices, build, &remote, &prefix)?;
                }
            }
            cases.rotate_left(1);
            builds.reverse();
            if builds.len() > 2 && run % 2 == 1 {
                builds.rotate_left(1);
            }
        }
        Ok(())
    })();
    let cleanup = check(ssh(peer).arg(format!(
        "rm -f {remote}/candidate {remote}/baseline {remote}/cpp {remote}/ffi {remote}/mlx && rmdir {remote}"
    )));
    result?;
    cleanup?;
    report::summarize(&dir, report::View::Summary)
}

#[cfg(test)]
mod tests {
    use super::{SIZES, WARMUP, cpp_args, trials};

    /// Both native peers see the same schedule and their own devices in cable order.
    #[test]
    fn cpp_schedule_and_cables() {
        let devices = r#"[[null,["a","b"]],[["c","d"],null]]"#;
        let left = cpp_args(devices, 0).unwrap();
        let right = cpp_args(devices, 1).unwrap();
        let end = 2 + 2 * SIZES.len();
        assert_eq!(left[..end], right[..end]);
        assert_eq!(left[..2], [WARMUP.to_string(), trials(0).to_string()]);
        for (pair, kib) in left[2..end].as_chunks::<2>().0.iter().zip(SIZES) {
            assert_eq!(pair, &[kib.to_string(), trials(kib).to_string()]);
        }
        assert_eq!(left[end..], ["--", "a", "b"]);
        assert_eq!(right[end..], ["--", "c", "d"]);
    }
}
