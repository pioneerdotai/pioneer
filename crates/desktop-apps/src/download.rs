use std::{
    cell::RefCell,
    fs::File,
    path::{Path, PathBuf},
    rc::Rc,
};

use tempfile::{NamedTempFile, TempDir};
use tokio::sync::mpsc::{Receiver, channel};
use url::{Origin, Url};

pub(super) struct Download {
    name: String,
    directory: TempDir,
}

impl Download {
    pub(super) fn name(&self) -> &str {
        &self.name
    }

    fn path(&self) -> PathBuf {
        self.directory.path().join("download")
    }

    pub(super) fn save(self, destination: &Path) -> std::io::Result<()> {
        let parent = destination
            .parent()
            .filter(|path| path.is_absolute())
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid save path")
            })?;
        // Keep the replacement on the destination volume so readers see the complete file.
        let mut staged = NamedTempFile::new_in(parent)?;
        std::io::copy(&mut File::open(self.path())?, staged.as_file_mut())?;
        staged.persist(destination)?;
        Ok(())
    }
}

fn allowed(candidate: &str, origin: &Origin) -> bool {
    let Ok(url) = Url::parse(candidate) else {
        return false;
    };
    if url.origin() != *origin || !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    match url.scheme() {
        "blob" => true,
        "http" | "https" => {
            let Some(file) = url
                .path()
                .strip_prefix("/api/files/")
                .and_then(|path| path.strip_suffix("/content"))
            else {
                return false;
            };
            !file.is_empty()
                && file
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                && url.query().is_none_or(|query| {
                    query.strip_prefix("version=").is_some_and(|version| {
                        !version.is_empty() && version.bytes().all(|byte| byte.is_ascii_digit())
                    })
                })
        }
        _ => false,
    }
}

pub(super) fn install<'a>(
    builder: wry::WebViewBuilder<'a>,
    origin: Origin,
) -> (wry::WebViewBuilder<'a>, Receiver<std::io::Result<Download>>) {
    let pending = Rc::new(RefCell::new(None::<(String, Download)>));
    let started = pending.clone();
    let (sender, receiver) = channel(1);
    let errors = sender.clone();
    let builder = builder
        .with_download_started_handler(move |url, destination| {
            let mut current = started.borrow_mut();
            if current.is_some() || errors.capacity() == 0 || !allowed(&url, &origin) {
                return false;
            }
            let name = destination
                .file_name()
                .and_then(|name| name.to_str())
                .filter(|name| {
                    !name.contains(['/', '\\', ':']) && !name.chars().any(char::is_control)
                })
                .unwrap_or("Export")
                .to_owned();
            match tempfile::tempdir() {
                Ok(directory) => {
                    let download = Download { name, directory };
                    *destination = download.path();
                    *current = Some((url, download));
                    true
                }
                Err(error) => {
                    let _ = errors.try_send(Err(error));
                    false
                }
            }
        })
        .with_download_completed_handler(move |url, _, success| {
            let mut current = pending.borrow_mut();
            if current
                .as_ref()
                .is_some_and(|(expected, _)| *expected == url)
            {
                let (_, download) = current.take().expect("matching download");
                let result = if success {
                    Ok(download)
                } else {
                    Err(std::io::Error::other("app download failed"))
                };
                let _ = sender.try_send(result);
            }
        });
    (builder, receiver)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_blobs_and_file_content_from_the_current_app() {
        let origin = Url::parse("https://sheets.apps.example/").unwrap().origin();
        for url in [
            "blob:https://sheets.apps.example/id",
            "https://sheets.apps.example/api/files/abc-123/content?version=2",
        ] {
            assert!(allowed(url, &origin), "{url}");
        }
        for url in [
            "blob:https://docs.apps.example/id",
            "blob:null/id",
            "https://docs.apps.example/api/files/abc/content",
            "https://sheets.apps.example/api/files/abc/content?inline=1",
            "https://sheets.apps.example/api/files/a%2Fb/content",
            "https://sheets.apps.example/_pioneer/view-bootstrap/secret",
            "file:///tmp/file",
        ] {
            assert!(!allowed(url, &origin), "{url}");
        }
    }

    #[test]
    fn only_saves_at_the_destination_after_a_path_has_been_chosen() {
        let directory = tempfile::tempdir().unwrap();
        let destination = directory.path().join("design.png");
        std::fs::write(&destination, b"existing").unwrap();
        let stage = || {
            let download = Download {
                name: "design.png".to_owned(),
                directory: tempfile::tempdir().unwrap(),
            };
            std::fs::write(download.path(), b"export").unwrap();
            download
        };
        let cancelled = stage();
        let cancelled_path = cancelled.path();
        drop(cancelled);
        assert!(!cancelled_path.exists());
        assert_eq!(std::fs::read(&destination).unwrap(), b"existing");

        stage().save(&destination).unwrap();
        assert_eq!(std::fs::read(destination).unwrap(), b"export");
    }
}
