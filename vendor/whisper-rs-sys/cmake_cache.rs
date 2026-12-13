use std::fs;
use std::path::Path;

/// Resolve the `CMake` toolchain file with the same env precedence as the `cmake` crate.
pub fn expected_toolchain_file(
    target: &str,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let underscored = target.replace('-', "_");
    let candidates = [
        format!("CMAKE_TOOLCHAIN_FILE_{target}"),
        format!("CMAKE_TOOLCHAIN_FILE_{underscored}"),
        "TARGET_CMAKE_TOOLCHAIN_FILE".to_string(),
        "CMAKE_TOOLCHAIN_FILE".to_string(),
    ];
    for key in &candidates {
        if let Some(val) = lookup(key) {
            if !val.is_empty() {
                return Some(val);
            }
        }
    }
    None
}

/// Remove an existing `CMake` build directory when its cached source dir, toolchain
/// file, or compiler paths are stale or missing so `CMake` can reconfigure cleanly.
pub fn clean_stale_cmake_build_dir(
    build_dir: &Path,
    expected_source_dir: &Path,
    expected_toolchain: Option<&str>,
) -> bool {
    if !build_dir.exists() {
        return false;
    }
    if !is_stale_cmake_build_dir(build_dir, expected_source_dir, expected_toolchain) {
        return false;
    }
    let _ = fs::remove_dir_all(build_dir);
    true
}

fn is_stale_cmake_build_dir(
    build_dir: &Path,
    expected_source_dir: &Path,
    expected_toolchain: Option<&str>,
) -> bool {
    let Ok(contents) = fs::read_to_string(build_dir.join("CMakeCache.txt")) else {
        return true;
    };

    if let Some(cached_home) = parse_cmake_cache_entry(&contents, "CMAKE_HOME_DIRECTORY") {
        if !cached_home.is_empty() && !same_path(Path::new(cached_home), expected_source_dir) {
            return true;
        }
    }

    let expected_tc = expected_toolchain.filter(|s| !s.is_empty());
    let cached_tc =
        parse_cmake_cache_entry(&contents, "CMAKE_TOOLCHAIN_FILE").filter(|s| !s.is_empty());
    match (expected_tc, cached_tc) {
        (Some(exp), Some(cached)) => {
            if !same_path(Path::new(cached), Path::new(exp)) || !Path::new(cached).exists() {
                return true;
            }
        }
        (Some(_), None) | (None, Some(_)) => return true,
        (None, None) => {}
    }

    for key in [
        "CMAKE_C_COMPILER",
        "CMAKE_CXX_COMPILER",
        "CMAKE_C_COMPILER_LAUNCHER",
        "CMAKE_CXX_COMPILER_LAUNCHER",
    ] {
        if let Some(val) = parse_cmake_cache_entry(&contents, key) {
            if !val.is_empty() && looks_like_path(val) && !Path::new(val).exists() {
                return true;
            }
        }
    }

    false
}

fn parse_cmake_cache_entry<'a>(contents: &'a str, key: &str) -> Option<&'a str> {
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with("//") {
            continue;
        }
        let Some(rest) = line.strip_prefix(key) else {
            continue;
        };
        if let Some(after_colon) = rest.strip_prefix(':') {
            if let Some((_, value)) = after_colon.split_once('=') {
                return Some(value);
            }
        } else if let Some(value) = rest.strip_prefix('=') {
            return Some(value);
        }
    }
    None
}

fn looks_like_path(val: &str) -> bool {
    Path::new(val).is_absolute() || val.contains('/') || val.contains('\\')
}

fn same_path(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let (Ok(ma), Ok(mb)) = (fs::metadata(a), fs::metadata(b)) {
            return ma.dev() == mb.dev() && ma.ino() == mb.ino();
        }
    }
    let norm = |p: &Path| {
        p.to_string_lossy()
            .trim_start_matches(r"\\?\")
            .replace('\\', "/")
            .trim_end_matches('/')
            .to_string()
    };
    norm(a) == norm(b)
}
