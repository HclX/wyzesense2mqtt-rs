use std::process::Command;

fn git_stdout(args: &[&str]) -> Option<String> {
    Command::new("git")
        .args(args)
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn is_true(val: &str) -> bool {
    matches!(val.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
}

fn main() {
    println!("cargo:rerun-if-changed=.git/HEAD");
    println!("cargo:rerun-if-changed=.git/refs/heads");
    println!("cargo:rerun-if-changed=.git/refs/tags");
    println!("cargo:rerun-if-env-changed=W2M_GIT_SHA");
    println!("cargo:rerun-if-env-changed=W2M_IS_RELEASE");
    println!("cargo:rerun-if-env-changed=W2M_BUILD_TIME");

    let is_release = match std::env::var("W2M_IS_RELEASE") {
        Ok(v) if !v.trim().is_empty() => is_true(&v),
        _ => git_stdout(&["describe", "--exact-match", "--tags", "--match", "v[0-9]*.[0-9]*.[0-9]*", "HEAD"]).is_some(),
    };

    let sha = std::env::var("W2M_GIT_SHA")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| git_stdout(&["rev-parse", "--short=7", "HEAD"]))
        .map(|s| s.chars().take(7).collect::<String>());

    let suffix = match (is_release, sha) {
        (true, _) | (false, None) => String::new(),
        (false, Some(s)) => format!("+{s}"),
    };
    println!("cargo:rustc-env=W2M_GIT_SUFFIX={suffix}");

    let build_time = std::env::var("W2M_BUILD_TIME")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|t| format!(" · built {t}"))
        .unwrap_or_default();
    println!("cargo:rustc-env=W2M_BUILD_TIME_SUFFIX={build_time}");
}
