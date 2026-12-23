pub mod sensors;
pub mod state;
pub mod dongles;
pub mod monitor;
pub mod app_config;

use std::path::{Path, PathBuf};

/// Moves a file that cannot be read out of the way, as `<name>.corrupt-<unix time>`,
/// so that nothing overwrites it.
pub(crate) fn set_aside(path: &Path) -> std::io::Result<PathBuf> {
    let at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".corrupt-{}", at));
    let to = path.with_file_name(name);
    std::fs::rename(path, &to)?;
    Ok(to)
}
