use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

const MAX_CONFIG_BYTES: u64 = 64 * 1024;
const CONFIG_DIR_NAME: &str = "azure-vpn";
const CONFIG_FILE_NAME: &str = "profile.json";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProfileError {
    BlankPath,
    NotAbsolute,
    NotXmlExtension,
    NotFound,
    NotRegularFile,
    Unreadable,
    NonUtf8Path,
    ConfigDirUnavailable,
    PersistFailed,
    LoadFailed,
}

impl ProfileError {
    pub fn user_message(&self) -> &'static str {
        match self {
            Self::BlankPath => "Select a valid Azure VPN XML profile file.",
            Self::NotAbsolute => "Profile path must be an absolute path.",
            Self::NotXmlExtension => {
                "Select an Azure VPN profile with a .xml extension."
            }
            Self::NotFound => "The selected profile file does not exist.",
            Self::NotRegularFile => {
                "Select a regular XML file, not a folder or link."
            }
            Self::Unreadable => "The selected profile file could not be read.",
            Self::NonUtf8Path => {
                "Profile path must be valid UTF-8 to be saved."
            }
            Self::ConfigDirUnavailable => {
                "Could not determine a private user configuration directory."
            }
            Self::PersistFailed => {
                "Could not save the selected profile path to user config."
            }
            Self::LoadFailed => {
                "Could not read the saved profile path from user config."
            }
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SavedProfile {
    profile_path: String,
}

/// Validates that a user-selected path is a non-blank, absolute, readable,
/// regular `.xml` file, returning the exact path without altering it.
pub fn validate_profile_path(path: &Path) -> Result<PathBuf, ProfileError> {
    let Some(raw) = path.to_str() else {
        return Err(ProfileError::NonUtf8Path);
    };
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(ProfileError::BlankPath);
    }
    if !path.is_absolute() {
        return Err(ProfileError::NotAbsolute);
    }
    let has_xml_ext = path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("xml"));
    if !has_xml_ext {
        return Err(ProfileError::NotXmlExtension);
    }

    let meta = fs::symlink_metadata(path).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            ProfileError::NotFound
        } else {
            ProfileError::Unreadable
        }
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(ProfileError::NotRegularFile);
    }

    fs::File::open(path).map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            ProfileError::NotFound
        } else {
            ProfileError::Unreadable
        }
    })?;

    Ok(path.to_path_buf())
}

pub fn display_filename(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| String::from("profile.xml"))
}

#[derive(Clone, Debug)]
pub struct ProfileStore {
    path: PathBuf,
}

impl ProfileStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn default_user_config() -> Result<Self, ProfileError> {
        let base = if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
            let candidate = PathBuf::from(xdg);
            if candidate.is_absolute() {
                candidate
            } else {
                home_config_dir()?
            }
        } else {
            home_config_dir()?
        };
        Ok(Self::new(base.join(CONFIG_DIR_NAME).join(CONFIG_FILE_NAME)))
    }

    pub fn config_path(&self) -> &Path {
        &self.path
    }

    pub fn load(&self) -> Result<Option<PathBuf>, ProfileError> {
        let meta = match fs::symlink_metadata(&self.path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ProfileError::LoadFailed),
        };
        if meta.file_type().is_symlink()
            || !meta.file_type().is_file()
            || meta.len() > MAX_CONFIG_BYTES
        {
            return Err(ProfileError::LoadFailed);
        }

        let file = fs::File::open(&self.path)
            .map_err(|_| ProfileError::LoadFailed)?;
        let mut contents = String::new();
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut contents)
            .map_err(|_| ProfileError::LoadFailed)?;
        if contents.len() as u64 > MAX_CONFIG_BYTES {
            return Err(ProfileError::LoadFailed);
        }

        let saved: SavedProfile = serde_json::from_str(&contents)
            .map_err(|_| ProfileError::LoadFailed)?;
        if saved.profile_path.trim().is_empty()
            || saved.profile_path.contains('\0')
        {
            return Err(ProfileError::LoadFailed);
        }
        let path = PathBuf::from(saved.profile_path);
        if !path.is_absolute() {
            return Err(ProfileError::LoadFailed);
        }
        Ok(Some(path))
    }

    pub fn save(&self, profile_path: &Path) -> Result<(), ProfileError> {
        let Some(raw) = profile_path.to_str() else {
            return Err(ProfileError::NonUtf8Path);
        };
        if raw.trim().is_empty()
            || raw.contains('\0')
            || !profile_path.is_absolute()
        {
            return Err(ProfileError::BlankPath);
        }

        let parent = self
            .path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .ok_or(ProfileError::PersistFailed)?;
        ensure_private_dir(parent)?;

        let payload = SavedProfile {
            profile_path: raw.to_owned(),
        };
        let encoded = serde_json::to_string_pretty(&payload)
            .map_err(|_| ProfileError::PersistFailed)?;

        let temp_path = unique_temp_path(parent);
        let write_result = (|| -> Result<(), ProfileError> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temp_path)
                .map_err(|_| ProfileError::PersistFailed)?;
            file.write_all(encoded.as_bytes())
                .and_then(|()| file.write_all(b"\n"))
                .and_then(|()| file.flush())
                .map_err(|_| ProfileError::PersistFailed)?;
            fs::set_permissions(&temp_path, fs::Permissions::from_mode(0o600))
                .map_err(|_| ProfileError::PersistFailed)?;
            fs::rename(&temp_path, &self.path)
                .map_err(|_| ProfileError::PersistFailed)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&temp_path);
        }
        write_result
    }
}

fn home_config_dir() -> Result<PathBuf, ProfileError> {
    let Some(home) = std::env::var_os("HOME") else {
        return Err(ProfileError::ConfigDirUnavailable);
    };
    let home_path = PathBuf::from(home);
    if !home_path.is_absolute() {
        return Err(ProfileError::ConfigDirUnavailable);
    }
    Ok(home_path.join(".config"))
}

fn ensure_private_dir(dir: &Path) -> Result<(), ProfileError> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder
        .create(dir)
        .map_err(|_| ProfileError::PersistFailed)?;
    let meta =
        fs::symlink_metadata(dir).map_err(|_| ProfileError::PersistFailed)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(ProfileError::PersistFailed);
    }
    if (meta.permissions().mode() & 0o077) != 0 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
            .map_err(|_| ProfileError::PersistFailed)?;
    }
    Ok(())
}

fn unique_temp_path(parent: &Path) -> PathBuf {
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    parent.join(format!(".profile.{pid}.{seq}.tmp"))
}
