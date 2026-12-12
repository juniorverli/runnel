//! Stage the complete tree, reject collisions, and roll back failed installation.
use super::Files;
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(super) struct Stage(pub(super) PathBuf);
impl Stage {
    pub(super) fn new(target: &Path) -> Result<Self, String> {
        check_path(target, Path::new(""))?;
        let absolute = std::env::current_dir()
            .map_err(|_| "could not locate working directory")?
            .join(target);
        let parent = absolute
            .ancestors()
            .find(|path| path.is_dir())
            .ok_or("target has no directory ancestor")?;
        let path = parent.join(format!(".runnel-init-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).map_err(|_| "could not create validation directory")?;
        Ok(Self(path))
    }
    pub(super) fn write(&self, files: &Files) -> Result<(), String> {
        for (relative, bytes) in files {
            let path = self.0.join(relative);
            fs::create_dir_all(path.parent().unwrap())
                .map_err(|_| "could not stage output directory")?;
            fs::write(path, bytes).map_err(|_| "could not stage output file")?;
        }
        Ok(())
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Refuse links and non-directory ancestors before any repository writes.
pub(super) fn check_path(root: &Path, relative: &Path) -> Result<(), String> {
    let mut path = root.to_path_buf();
    let parts: Vec<_> = relative.components().collect();
    for index in 0..=parts.len() {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err("output paths must not contain symlinks".into());
            }
            Ok(metadata) if index < parts.len() && !metadata.is_dir() => {
                return Err("output parent is not a directory".into());
            }
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err("output path could not be inspected".into());
            }
            _ => {}
        }
        if let Some(part) = parts.get(index) {
            path.push(part);
        }
    }
    Ok(())
}

/// `ids` are the connection folders this run creates (the connection and, with `--with transform`, its Runnel Transform one).
pub(super) fn preflight(
    root: &Path,
    files: &Files,
    ids: &[&str],
    force: bool,
) -> Result<(), String> {
    for id in ids {
        let connection = PathBuf::from(format!("connections/{id}"));
        check_path(root, &connection)?;
        if root.join(&connection).exists() && !force {
            return Err(format!(
                "connection {id} already exists; use --force to replace it"
            ));
        }
    }
    for (relative, bytes) in files {
        check_path(root, relative)?;
        let path = root.join(relative);
        if path.exists() {
            if !path.is_file() {
                return Err("output file is occupied by a directory".into());
            }
            let previous = fs::read(path).map_err(|_| "existing output could not be read")?;
            if previous != *bytes && relative != Path::new("product.lock") && !force {
                return Err(format!(
                    "{} already exists with different content; use --force to replace it",
                    relative.display()
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn publish(root: &Path, files: &Files) -> Result<(), String> {
    let mut written: Vec<(PathBuf, Option<Vec<u8>>)> = Vec::new();
    let mut directories = Vec::new();
    let result = (|| {
        for (relative, bytes) in files {
            check_path(root, relative)?;
            let path = root.join(relative);
            let previous = if path.exists() {
                Some(fs::read(&path).map_err(|_| "could not read output before installation")?)
            } else {
                None
            };
            if previous.as_deref() == Some(bytes) {
                continue;
            }
            let mut missing: Vec<_> = path
                .parent()
                .unwrap()
                .ancestors()
                .take_while(|parent| !parent.exists())
                .map(Path::to_path_buf)
                .collect();
            missing.reverse();
            for directory in missing {
                fs::create_dir(&directory).map_err(|_| "could not create output directory")?;
                directories.push(directory);
            }
            // Replace by rename so an interrupted write cannot truncate the previous file.
            let temporary = path.with_file_name(format!(".runnel-write-{}", uuid::Uuid::new_v4()));
            if fs::write(&temporary, bytes)
                .and_then(|()| fs::rename(&temporary, &path))
                .is_err()
            {
                let _ = fs::remove_file(temporary);
                return Err("could not install output file".to_owned());
            }
            written.push((path, previous));
        }
        Ok(())
    })();
    if result.is_err() {
        for (path, previous) in written.into_iter().rev() {
            if let Some(bytes) = previous {
                let _ = fs::write(path, bytes);
            } else {
                let _ = fs::remove_file(path);
            }
        }
        for directory in directories.into_iter().rev() {
            let _ = fs::remove_dir(directory);
        }
    }
    result
}
