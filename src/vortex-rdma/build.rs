// SPDX-License-Identifier: Apache-2.0

//! Builds what this crate links statically: libibverbs and the irdma
//! provider of a pinned rdma-core, and the C shim.
//!
//! rdma-core is fetched by tag and checked against a commit, not vendored,
//! and built by its own CMake files for the three archives needed. It takes
//! git, cmake, make and musl-gcc, which Firecracker's devtool container has.
//! Without them the build fails here: there is no build without RDMA.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::{env, fs};

const URL: &str = "https://github.com/linux-rdma/rdma-core.git";
const TAG: &str = "v50.0";
const COMMIT: &str = "bc6b4bc134532e952fe7f8efc251e1f89b912098";

/// The CMake target of each archive, its directory in the build tree and its
/// name. In link order: each archive comes before the ones it needs.
const ARCHIVES: [(&str, &str, &str); 3] = [
    ("irdma", "lib/statics", "irdma-rdmav34"),
    ("ibverbs-static", "lib/statics", "ibverbs"),
    ("rdma_util", "util", "rdma_util"),
];

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/shim.c");
    let target = env::var("TARGET").expect("cargo sets TARGET");
    let Some(arch) = target.strip_suffix("-unknown-linux-musl") else {
        panic!(
            "vortex-rdma links rdma-core statically and builds only for a musl target, as \
             `tools/devtool build` does; this target is {target}"
        );
    };
    let out = PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    let (src, build, kernel) = (out.join("rdma-core"), out.join("build"), out.join("kernel"));
    let archive =
        |(_, dir, name): &(&str, &str, &str)| build.join(dir).join(format!("lib{name}.a"));

    if !ARCHIVES.iter().all(|a| archive(a).exists()) {
        for dir in [&src, &build, &kernel] {
            // Left by a build that failed half way.
            let _ = fs::remove_dir_all(dir);
        }
        run(
            "fetch rdma-core",
            Command::new("git")
                .args(["clone", "--quiet", "--depth", "1", "--branch", TAG, URL])
                .arg(&src),
        );
        let head = Command::new("git")
            .arg("-C")
            .arg(&src)
            .args(["rev-parse", "HEAD"])
            .output()
            .expect("git runs");
        assert_eq!(
            String::from_utf8_lossy(&head.stdout).trim(),
            COMMIT,
            "vortex-rdma: tag {TAG} of {URL} is not the pinned commit"
        );
        // musl-gcc does not look where the kernel's headers are installed.
        fs::create_dir(&kernel).expect("OUT_DIR is writable");
        for (name, at) in [
            ("linux", "/usr/include/linux".to_owned()),
            ("asm-generic", "/usr/include/asm-generic".to_owned()),
            ("asm", format!("/usr/include/{arch}-linux-gnu/asm")),
        ] {
            std::os::unix::fs::symlink(at, kernel.join(name)).expect("OUT_DIR is writable");
        }
        run(
            "configure rdma-core",
            Command::new("cmake")
                .arg("-S")
                .arg(&src)
                .arg("-B")
                .arg(&build)
                .arg(format!("-DCMAKE_C_FLAGS=-I{}", kernel.display()))
                .args([
                    "-DCMAKE_C_COMPILER=musl-gcc",
                    "-DCMAKE_BUILD_TYPE=Release",
                    // Rust links a musl executable position-independent.
                    "-DCMAKE_POSITION_INDEPENDENT_CODE=ON",
                    "-DENABLE_STATIC=1",
                    // Without libnl: devices are found through sysfs.
                    "-DENABLE_RESOLVE_NEIGH=0",
                    "-DCMAKE_DISABLE_FIND_PACKAGE_UDev=TRUE",
                    "-DENABLE_VALGRIND=0",
                    "-DNO_MAN_PAGES=1",
                    "-DNO_PYVERBS=1",
                ]),
        );
        run(
            "build rdma-core",
            Command::new("cmake")
                .arg("--build")
                .arg(&build)
                .arg("--parallel")
                .arg(env::var("NUM_JOBS").expect("cargo sets NUM_JOBS"))
                .arg("--target")
                .args(ARCHIVES.map(|(target, ..)| target)),
        );
    }

    // RDMA_STATIC_PROVIDERS makes the shim's ibv_get_device_list register
    // the provider, which nothing else refers to in a static link.
    let object = out.join("shim.o");
    run(
        "compile the shim",
        Command::new("musl-gcc")
            .args(["-O2", "-fPIC", "-Wall", "-Werror"])
            .args(["-DRDMA_STATIC_PROVIDERS=irdma", "-c", "src/shim.c", "-o"])
            .arg(&object)
            .arg("-I")
            .arg(build.join("include"))
            .arg("-I")
            .arg(&kernel),
    );
    let shim = out.join("libvortex_rdma_shim.a");
    run(
        "archive the shim",
        Command::new("ar").arg("rcs").arg(&shim).arg(&object),
    );

    // The shim first: it is what needs the provider.
    link(&out, "vortex_rdma_shim");
    for a in &ARCHIVES {
        link(
            archive(a).parent().expect("an archive is in a directory"),
            a.2,
        );
    }
}

fn link(dir: &Path, name: &str) {
    println!("cargo:rustc-link-search=native={}", dir.display());
    println!("cargo:rustc-link-lib=static={name}");
}

fn run(what: &str, cmd: &mut Command) {
    let status = cmd
        .status()
        .unwrap_or_else(|err| panic!("vortex-rdma: cannot {what}: {cmd:?}: {err}"));
    assert!(
        status.success(),
        "vortex-rdma: cannot {what}: {cmd:?}: {status}"
    );
}
