//! Builds libtinysql.a from the Go sources of the unified C ABI
//! (bindings/c) and links it statically.
//!
//! Set TINYSQL_LIB_DIR to a directory containing a prebuilt `libtinysql.a`
//! (for example, from `go build -buildmode=c-archive`) to skip the Go build,
//! e.g. when cross-compiling or when Go is not installed.

use std::env;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=TINYSQL_LIB_DIR");
    println!("cargo:rerun-if-env-changed=GO");
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();

    let (lib_dir, lib_name) = match env::var_os("TINYSQL_LIB_DIR") {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            let archive = dir.join("libtinysql.a");
            println!("cargo:rerun-if-changed={}", archive.display());
            if matches!(target_os.as_str(), "macos" | "ios") {
                (stage_prebuilt_archive(&archive), "tinysql_embed")
            } else {
                (dir, "tinysql")
            }
        }
        None => (build_with_go(&target_os), "tinysql"),
    };
    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=static={lib_name}");

    // System libraries required by the Go runtime inside the archive.
    match target_os.as_str() {
        "macos" | "ios" => {
            println!("cargo:rustc-link-lib=framework=CoreFoundation");
            println!("cargo:rustc-link-lib=framework=Security");
            println!("cargo:rustc-link-lib=resolv");
        }
        "windows" => {
            for lib in ["ws2_32", "userenv", "bcrypt", "ntdll", "winmm"] {
                println!("cargo:rustc-link-lib={lib}");
            }
        }
        _ => {
            for lib in ["pthread", "dl", "m"] {
                println!("cargo:rustc-link-lib={lib}");
            }
        }
    }
}

fn stage_prebuilt_archive(archive: &Path) -> PathBuf {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("Cargo provides OUT_DIR"));
    // Darwin's linker can prefer a dylib during the final name lookup.
    // Stage under a separate name so a sibling shared library cannot match.
    let staged = out.join("libtinysql_embed.a");
    if let Err(err) = fs::remove_file(&staged) {
        if err.kind() != ErrorKind::NotFound {
            panic!("cannot replace {}: {err}", staged.display());
        }
    }
    if fs::hard_link(archive, &staged).is_err() {
        fs::copy(archive, &staged)
            .unwrap_or_else(|err| panic!("cannot stage {}: {err}", archive.display()));
    }
    out
}

fn build_with_go(target_os: &str) -> PathBuf {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let root = manifest
        .ancestors()
        .find(|dir| dir.join("go.mod").is_file() && dir.join("bindings/c").is_dir())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| {
            panic!(
                "tinySQL Go sources not found above {}; set TINYSQL_LIB_DIR to a directory with libtinysql.a",
                manifest.display()
            )
        });
    for path in [
        "go.mod",
        "go.sum",
        "bindings/c",
        "internal",
        "driver",
        "sqlutil",
        "standards",
    ] {
        println!("cargo:rerun-if-changed={}", root.join(path).display());
    }
    if let Ok(entries) = std::fs::read_dir(&root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|ext| ext == "go") {
                println!("cargo:rerun-if-changed={}", path.display());
            }
        }
    }

    let out = PathBuf::from(env::var("OUT_DIR").unwrap());
    let archive = out.join("libtinysql.a");
    let go = env::var("GO").unwrap_or_else(|_| "go".to_string());
    let mut command = Command::new(&go);
    command
        .current_dir(&root)
        .args(["build", "-trimpath", "-buildmode=c-archive", "-o"])
        .arg(&archive)
        .arg("./bindings/c")
        .env("CGO_ENABLED", "1");
    if let Some(goos) = go_os(target_os) {
        command.env("GOOS", goos);
    }
    if let Some(goarch) = go_arch(&env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default()) {
        command.env("GOARCH", goarch);
    }
    let status = command.status().unwrap_or_else(|error| {
        panic!("failed to run `{go}` ({error}); install Go or set TINYSQL_LIB_DIR")
    });
    if !status.success() {
        panic!("`{go} build -buildmode=c-archive ./bindings/c` failed with {status}");
    }
    out
}

fn go_os(target_os: &str) -> Option<&'static str> {
    Some(match target_os {
        "linux" => "linux",
        "android" => "android",
        "macos" => "darwin",
        "ios" => "ios",
        "windows" => "windows",
        "freebsd" => "freebsd",
        _ => return None,
    })
}

fn go_arch(target_arch: &str) -> Option<&'static str> {
    Some(match target_arch {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "386",
        "arm" => "arm",
        "riscv64" => "riscv64",
        _ => return None,
    })
}
