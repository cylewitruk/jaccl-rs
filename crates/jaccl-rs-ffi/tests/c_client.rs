//! Compiles `tests/c/client.c` against `include/jaccl_rs.h`, links it to the
//! built shared library and runs it. Skips, with a message, where
//! no C compiler is available.

use std::env;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;

#[cfg(target_os = "linux")]
const DYLIB: &str = "libjaccl_rs_ffi.so";
#[cfg(not(target_os = "linux"))]
const DYLIB: &str = "libjaccl_rs_ffi.dylib";

/// The directory holding the freshest built dylib: beside this test binary
/// (`target/<profile>/deps`), or, with Cargo's per-unit build directories
/// (`build/<package>/<hash>/out`), the newest among this package's units.
fn dylib_dir() -> Option<PathBuf> {
    let exe = env::current_exe().ok()?;
    let here = exe.parent()?;
    if here.join(DYLIB).exists() {
        return Some(here.to_path_buf());
    }
    let units = here.parent()?.parent()?;
    fs::read_dir(units)
        .ok()?
        .filter_map(|unit| Some(unit.ok()?.path().join("out")))
        .filter_map(|out| {
            let modified = out.join(DYLIB).metadata().ok()?.modified().ok()?;
            Some((modified, out))
        })
        .max()
        .map(|(_, out)| out)
}

#[test]
fn c_client_uses_the_abi() {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let deps = dylib_dir().expect("the built C library");
    let client = Path::new(env!("CARGO_TARGET_TMPDIR")).join("jaccl_rs_client");
    let compiled = Command::new("cc")
        .args(["-std=c11", "-Wall", "-Wextra", "-Werror", "-I"])
        .arg(manifest.join("include"))
        .arg(manifest.join("tests/c/client.c"))
        .arg("-L")
        .arg(&deps)
        .arg("-ljaccl_rs_ffi")
        .arg(format!("-Wl,-rpath,{}", deps.display()))
        .arg("-o")
        .arg(&client)
        .status();
    match compiled {
        Ok(status) if status.success() => {}
        Ok(status) => panic!("compiling the C client failed: {status}"),
        Err(error) => {
            eprintln!("skipping: no C compiler ({error})");
            return;
        }
    }
    let coordinator = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let output = Command::new(&client).arg(coordinator).output().unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");
}
