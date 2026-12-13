#[path = "../../../vendor/whisper-rs-sys/cmake_cache.rs"]
mod cmake_cache;

use std::fs;
use std::path::Path;

fn write_file(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, contents).unwrap();
}

#[test]
fn expected_toolchain_file_follows_cmake_crate_precedence() {
    let target = "x86_64-unknown-linux-musl";
    let found = cmake_cache::expected_toolchain_file(target, |key| match key {
        "CMAKE_TOOLCHAIN_FILE_x86_64-unknown-linux-musl" => Some("/exact-dash.cmake".into()),
        "CMAKE_TOOLCHAIN_FILE_x86_64_unknown_linux_musl" => Some("/underscored.cmake".into()),
        "TARGET_CMAKE_TOOLCHAIN_FILE" => Some("/target.cmake".into()),
        "CMAKE_TOOLCHAIN_FILE" => Some("/generic.cmake".into()),
        _ => None,
    });
    assert_eq!(found.as_deref(), Some("/exact-dash.cmake"));

    let found = cmake_cache::expected_toolchain_file(target, |key| match key {
        "CMAKE_TOOLCHAIN_FILE_x86_64-unknown-linux-musl" => Some(String::new()),
        "CMAKE_TOOLCHAIN_FILE_x86_64_unknown_linux_musl" => Some("/underscored.cmake".into()),
        "CMAKE_TOOLCHAIN_FILE" => Some("/generic.cmake".into()),
        _ => None,
    });
    assert_eq!(found.as_deref(), Some("/underscored.cmake"));

    let found = cmake_cache::expected_toolchain_file(target, |key| match key {
        "TARGET_CMAKE_TOOLCHAIN_FILE" => Some("/target.cmake".into()),
        "CMAKE_TOOLCHAIN_FILE" => Some("/generic.cmake".into()),
        _ => None,
    });
    assert_eq!(found.as_deref(), Some("/target.cmake"));

    let found = cmake_cache::expected_toolchain_file(target, |key| match key {
        "CMAKE_TOOLCHAIN_FILE" => Some("/generic.cmake".into()),
        _ => None,
    });
    assert_eq!(found.as_deref(), Some("/generic.cmake"));

    let none = cmake_cache::expected_toolchain_file(target, |_| None);
    assert_eq!(none, None);
}

#[test]
fn clears_build_dir_when_zigbuild_toolchain_version_disappears() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("whisper.cpp");
    fs::create_dir_all(&src_dir).unwrap();
    let build_dir = tmp.path().join("build");
    let new_tc = tmp.path().join("zigbuild-0.25.0/toolchain.cmake");
    write_file(&new_tc, "# 0.25.0\n");

    let missing_old_toolchain = tmp.path().join("zigbuild-0.24.1/toolchain.cmake");
    let missing_old_compiler = tmp.path().join("zigbuild-0.24.1/zigcc.sh");
    write_file(
        &build_dir.join("CMakeCache.txt"),
        &format!(
            "CMAKE_HOME_DIRECTORY:INTERNAL={}\nCMAKE_TOOLCHAIN_FILE:FILEPATH={}\nCMAKE_C_COMPILER:FILEPATH={}\n",
            src_dir.display(),
            missing_old_toolchain.display(),
            missing_old_compiler.display(),
        ),
    );
    write_file(
        &build_dir.join("CMakeFiles/3.31.6/CMakeSystem.cmake"),
        &format!("include(\"{}\")\n", missing_old_toolchain.display()),
    );

    assert!(cmake_cache::clean_stale_cmake_build_dir(
        &build_dir,
        &src_dir,
        Some(&new_tc.to_string_lossy()),
    ));
    assert!(!build_dir.exists());
}

#[test]
fn clears_build_dir_when_toolchain_changes_even_if_old_still_exists() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("whisper.cpp");
    fs::create_dir_all(&src_dir).unwrap();
    let build_dir = tmp.path().join("build");
    let old_tc = tmp.path().join("zigbuild-0.24.1/toolchain.cmake");
    let new_tc = tmp.path().join("zigbuild-0.25.0/toolchain.cmake");
    let cc = tmp.path().join("zigbuild-0.24.1/zigcc.sh");
    write_file(&old_tc, "# 0.24.1\n");
    write_file(&new_tc, "# 0.25.0\n");
    write_file(&cc, "#!/bin/sh\n");

    write_file(
        &build_dir.join("CMakeCache.txt"),
        &format!(
            "CMAKE_HOME_DIRECTORY:INTERNAL={}\nCMAKE_TOOLCHAIN_FILE:FILEPATH={}\nCMAKE_C_COMPILER:FILEPATH={}\n",
            src_dir.display(),
            old_tc.display(),
            cc.display(),
        ),
    );

    assert!(cmake_cache::clean_stale_cmake_build_dir(
        &build_dir,
        &src_dir,
        Some(&new_tc.to_string_lossy()),
    ));
    assert!(!build_dir.exists());
}

#[test]
fn clears_build_dir_when_compiler_path_or_source_dir_is_stale_or_cache_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("whisper.cpp");
    fs::create_dir_all(&src_dir).unwrap();

    // Missing compiler path without a toolchain file.
    let build_missing_cc = tmp.path().join("build-missing-cc");
    let gone_cxx = tmp.path().join("gone/zigcxx.sh");
    write_file(
        &build_missing_cc.join("CMakeCache.txt"),
        &format!(
            "CMAKE_HOME_DIRECTORY:INTERNAL={}\nCMAKE_CXX_COMPILER:FILEPATH={}\n",
            src_dir.display(),
            gone_cxx.display(),
        ),
    );
    assert!(cmake_cache::clean_stale_cmake_build_dir(
        &build_missing_cc,
        &src_dir,
        None,
    ));
    assert!(!build_missing_cc.exists());

    // Relocated source directory.
    let build_moved_src = tmp.path().join("build-moved-src");
    let other_src = tmp.path().join("other/whisper.cpp");
    fs::create_dir_all(&other_src).unwrap();
    write_file(
        &build_moved_src.join("CMakeCache.txt"),
        &format!("CMAKE_HOME_DIRECTORY:INTERNAL={}\n", other_src.display()),
    );
    assert!(cmake_cache::clean_stale_cmake_build_dir(
        &build_moved_src,
        &src_dir,
        None,
    ));
    assert!(!build_moved_src.exists());

    // Build directory exists without CMakeCache.txt.
    let build_partial = tmp.path().join("build-partial");
    write_file(&build_partial.join("CMakeFiles/partial"), "x");
    assert!(cmake_cache::clean_stale_cmake_build_dir(
        &build_partial,
        &src_dir,
        None,
    ));
    assert!(!build_partial.exists());
}

#[test]
fn keeps_valid_build_dir_intact_and_ignores_missing_build_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("whisper.cpp");
    fs::create_dir_all(&src_dir).unwrap();
    let build_dir = tmp.path().join("build");

    // Non-existent build dir is a no-op.
    assert!(!cmake_cache::clean_stale_cmake_build_dir(
        &build_dir, &src_dir, None
    ));

    let tc = tmp.path().join("zigbuild-0.25.0/toolchain.cmake");
    let cc = tmp.path().join("zigbuild-0.25.0/zigcc.sh");
    write_file(&tc, "# 0.25.0\n");
    write_file(&cc, "#!/bin/sh\n");
    write_file(
        &build_dir.join("CMakeCache.txt"),
        &format!(
            "// Generated\nCMAKE_HOME_DIRECTORY:INTERNAL={}\nCMAKE_TOOLCHAIN_FILE:FILEPATH={}\nCMAKE_C_COMPILER:FILEPATH={}\nCMAKE_CXX_COMPILER:FILEPATH=c++\nCMAKE_C_COMPILER_LAUNCHER:STRING=sccache\n",
            src_dir.display(),
            tc.display(),
            cc.display(),
        ),
    );

    assert!(!cmake_cache::clean_stale_cmake_build_dir(
        &build_dir,
        &src_dir,
        Some(&tc.to_string_lossy()),
    ));
    assert!(build_dir.join("CMakeCache.txt").is_file());
}
