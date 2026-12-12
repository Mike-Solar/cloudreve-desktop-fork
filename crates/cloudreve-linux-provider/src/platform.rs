use anyhow::{Context, Result};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

const AUTOSTART_FILE: &str = "cloudreve.desktop";

fn autostart_path() -> Result<PathBuf> {
    Ok(dirs::config_dir()
        .context("Failed to locate the XDG config directory")?
        .join("autostart")
        .join(AUTOSTART_FILE))
}

pub fn auto_start_enabled() -> Result<bool> {
    autostart_path()?
        .try_exists()
        .context("Failed to check the XDG autostart entry")
}

pub fn set_auto_start(enabled: bool) -> Result<bool> {
    let path = autostart_path()?;
    if enabled {
        let executable = std::env::var_os("APPIMAGE")
            .map(PathBuf::from)
            .unwrap_or(std::env::current_exe().context("Failed to locate the application")?);
        write_entry(&path, &executable)?;
        Ok(true)
    } else {
        remove_entry(&path)?;
        Ok(false)
    }
}

fn write_entry(path: &Path, executable: &Path) -> Result<()> {
    let directory = path
        .parent()
        .context("Autostart path has no parent directory")?;
    fs::create_dir_all(directory).context("Failed to create the XDG autostart directory")?;
    let mut temporary = NamedTempFile::new_in(directory)?;
    writeln!(temporary, "[Desktop Entry]")?;
    writeln!(temporary, "Type=Application")?;
    writeln!(temporary, "Version=1.0")?;
    writeln!(temporary, "Name=Cloudreve")?;
    writeln!(temporary, "Comment=Cloudreve Desktop Sync Client")?;
    writeln!(temporary, "Exec={}", quote_executable(executable))?;
    writeln!(temporary, "Terminal=false")?;
    writeln!(temporary, "X-GNOME-Autostart-enabled=true")?;
    temporary
        .persist(path)
        .context("Failed to install the XDG autostart entry")?;
    Ok(())
}

fn remove_entry(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).context("Failed to remove the XDG autostart entry"),
    }
}

fn quote_executable(executable: &Path) -> String {
    let value = executable.to_string_lossy();
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('`', "\\`")
            .replace('$', "\\$")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn installs_and_removes_an_xdg_autostart_entry() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("autostart/cloudreve.desktop");
        write_entry(&path, Path::new("/opt/Cloudreve/cloudreve desktop")).unwrap();
        assert!(path.exists());
        let entry = fs::read_to_string(&path).unwrap();
        assert!(entry.contains("Exec=\"/opt/Cloudreve/cloudreve desktop\"\n"));
        assert!(entry.contains("X-GNOME-Autostart-enabled=true\n"));

        remove_entry(&path).unwrap();
        assert!(!path.exists());
        remove_entry(&path).unwrap();
    }

    #[test]
    fn escapes_desktop_exec_metacharacters() {
        assert_eq!(
            quote_executable(Path::new("/tmp/a$b`c\"d\\e")),
            "\"/tmp/a\\$b\\`c\\\"d\\\\e\""
        );
    }
}
