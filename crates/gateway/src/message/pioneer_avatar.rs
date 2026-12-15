//! The personal avatar belongs to the viewer in a workspace, independently
//! of the thread title, agent settings and the viewer's own profile picture.
mod gaze;

use super::MessageProcessor;
use anyhow::{Result, ensure};
use pioneer_protocol::{
    PioneerAvatar, PioneerAvatarFrame, PrincipalId, SYSTEM_AGENT_AVATAR_MAX_BYTES,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn avatar_seed(owner: &PrincipalId, workspace: &str) -> String {
    digest(format!("{}\0{workspace}", owner.as_str()).as_bytes())
}

impl MessageProcessor {
    fn pioneer_avatar_dir(&self, owner: &PrincipalId) -> PathBuf {
        self.artifact_runtime_home
            .join("pioneer-avatars")
            .join(digest(owner.as_str().as_bytes()))
    }

    // Provision unopened workspaces as well. Keep the list/create response off
    // the rendering path and process this user's workspaces sequentially.
    pub(super) fn provision_pioneer_avatars(&self, owner: &PrincipalId, workspaces: &[String]) {
        if workspaces.is_empty() {
            return;
        }
        let dir = self.pioneer_avatar_dir(owner);
        let seeds = workspaces
            .iter()
            .map(|id| avatar_seed(owner, id))
            .collect::<Vec<_>>();
        tokio::task::spawn_blocking(move || {
            for seed in seeds {
                if let Err(error) = ensure_pair(&dir, &seed) {
                    tracing::warn!(%error, "could not provision Pioneer avatar");
                }
            }
        });
    }

    pub(super) async fn pioneer_avatar(
        &self,
        owner: &PrincipalId,
        workspace: &str,
    ) -> Option<PioneerAvatar> {
        let dir = self.pioneer_avatar_dir(owner);
        let seed = avatar_seed(owner, workspace);
        let result = tokio::task::spawn_blocking(move || ensure_pair(&dir, &seed)).await;
        match result {
            Ok(Ok(pair)) => Some(pair),
            Ok(Err(error)) => {
                tracing::warn!(%error, "could not prepare Pioneer avatar");
                None
            }
            Err(error) => {
                tracing::warn!(%error, "Pioneer avatar worker failed");
                None
            }
        }
    }

    pub(crate) async fn pioneer_avatar_bytes(
        &self,
        owner: &PrincipalId,
        revision: &str,
    ) -> Option<Vec<u8>> {
        if !valid_digest(revision) {
            return None;
        }
        let path = self
            .pioneer_avatar_dir(owner)
            .join(format!("{revision}.webp"));
        let bytes = tokio::fs::read(path).await.ok()?;
        (bytes.len() <= SYSTEM_AGENT_AVATAR_MAX_BYTES && digest(&bytes) == revision)
            .then_some(bytes)
    }
}

fn valid_digest(revision: &str) -> bool {
    revision.len() == 64
        && revision
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn published_pair(dir: &Path, manifest: &Path) -> Option<PioneerAvatar> {
    let avatar: PioneerAvatar = serde_json::from_slice(&fs::read(manifest).ok()?).ok()?;
    for revision in [&avatar.static_revision, &avatar.animated_revision] {
        if !valid_digest(revision) {
            return None;
        }
        let file = fs::metadata(dir.join(format!("{revision}.webp"))).ok()?;
        if !file.is_file() || !(1..=SYSTEM_AGENT_AVATAR_MAX_BYTES as u64).contains(&file.len()) {
            return None;
        }
    }
    Some(avatar)
}

fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
    temp.write_all(bytes)?;
    temp.persist(path)?;
    Ok(())
}

// The still is frame zero. Measure its silhouette just once, ignoring faint
// antialiasing at the edges. The center can be below the canvas center when
// most of the extra space is above the character for its jump.
fn rest_frame(still: &[u8]) -> Result<PioneerAvatarFrame> {
    let image = image::load_from_memory_with_format(still, image::ImageFormat::WebP)?.into_rgba8();
    let (width, height) = image.dimensions();
    let (mut left, mut top, mut right, mut bottom) = (width, height, 0, 0);
    for (x, y, pixel) in image.enumerate_pixels() {
        if pixel[3] >= 128 {
            left = left.min(x);
            top = top.min(y);
            right = right.max(x + 1);
            bottom = bottom.max(y + 1);
        }
    }
    ensure!(
        width == height && right > left && bottom > top,
        "invalid Pioneer avatar silhouette"
    );
    let edge = (right - left).max(bottom - top);
    let unit = 1000. / edge as f32;
    let offset = |start: u32, end: u32| (500. - (start + end) as f32 * 0.5 * unit).round() as i16;
    Ok(PioneerAvatarFrame {
        scale_milli: (width as f32 * unit).round() as u16,
        offset_x_milli: offset(left, right),
        offset_y_milli: offset(top, bottom),
    })
}

fn ensure_pair(dir: &Path, seed: &str) -> Result<PioneerAvatar> {
    let manifest = dir.join(format!("{seed}.json"));
    if let Some(pair) = published_pair(dir, &manifest)
        && pair.rest_frame.is_some()
    {
        return Ok(pair);
    }
    fs::create_dir_all(dir)?;
    // Two devices may open the same workspace during first sign-in. A foreground
    // request must not queue behind generation for an unrelated workspace.
    let lock = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(manifest.with_extension("lock"))?;
    fs4::FileExt::lock(&lock)?;
    if let Some(mut pair) = published_pair(dir, &manifest) {
        if pair.rest_frame.is_some() {
            return Ok(pair);
        }
        // Older manifests already have both WebPs. Keep their immutable
        // revisions and update only the manifest under the same lock.
        if let Ok(still) = fs::read(dir.join(format!("{}.webp", pair.static_revision)))
            && digest(&still) == pair.static_revision
            && let Ok(frame) = rest_frame(&still)
        {
            pair.rest_frame = Some(frame);
            publish(&manifest, &serde_json::to_vec(&pair)?)?;
            return Ok(pair);
        }
    }
    let (still, animated) = gaze::render(seed)?;
    let save = |bytes: &[u8]| -> Result<String> {
        anyhow::ensure!(
            bytes.len() <= SYSTEM_AGENT_AVATAR_MAX_BYTES,
            "Pioneer avatar exceeds image budget"
        );
        let revision = digest(bytes);
        publish(&dir.join(format!("{revision}.webp")), bytes)?;
        Ok(revision)
    };
    let pair = PioneerAvatar {
        static_revision: save(&still)?,
        animated_revision: save(&animated)?,
        rest_frame: Some(rest_frame(&still)?),
    };
    // Publish both revisions together only after the two immutable files exist.
    publish(&manifest, &serde_json::to_vec(&pair)?)?;
    Ok(pair)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{AnimationDecoder, codecs::webp::WebPDecoder};
    use std::io::Cursor;

    #[test]
    fn resting_pose_fills_the_slot_and_leaves_the_jump_above_it() {
        // An 8x6 body in a 10x10 canvas. Its center is one pixel below center.
        let image = image::RgbaImage::from_fn(10, 10, |x, y| {
            let inside = (1..9).contains(&x) && (3..9).contains(&y);
            image::Rgba([0, 0, 0, if inside { 255 } else { 1 }])
        });
        let mut webp = Cursor::new(Vec::new());
        image.write_to(&mut webp, image::ImageFormat::WebP).unwrap();
        assert_eq!(
            rest_frame(webp.get_ref()).unwrap(),
            PioneerAvatarFrame {
                scale_milli: 1250,
                offset_x_milli: -125,
                offset_y_milli: -250,
            }
        );
    }

    #[test]
    fn paired_avatar_is_reused_and_recovers_a_missing_file() {
        let home = tempfile::tempdir().unwrap();
        let dir = home.path();
        let alice = PrincipalId::new("A".repeat(21)).unwrap();
        let bob = PrincipalId::new("B".repeat(21)).unwrap();
        let seed = avatar_seed(&alice, "workspace-a");
        assert_ne!(seed, avatar_seed(&alice, "workspace-b"));
        assert_ne!(seed, avatar_seed(&bob, "workspace-a"));
        let pair = ensure_pair(dir, &seed).unwrap();
        let still = dir.join(format!("{}.webp", pair.static_revision));
        let animated = dir.join(format!("{}.webp", pair.animated_revision));
        let still_bytes = fs::read(&still).unwrap();
        let animated_bytes = fs::read(&animated).unwrap();
        assert_eq!(pair.static_revision, digest(&still_bytes));
        assert_eq!(pair.animated_revision, digest(&animated_bytes));
        let first = image::load_from_memory(&still_bytes).unwrap().into_rgba8();
        let decoder = WebPDecoder::new(Cursor::new(&animated_bytes)).unwrap();
        assert!(decoder.has_animation());
        let frames = decoder.into_frames().collect_frames().unwrap();
        assert_eq!(&first, frames[0].buffer());
        assert!(frames.iter().any(|frame| frame.buffer() != &first));
        // The full motion should fill the square on its longest axis without
        // touching an edge. Measure the decoded pixels, including antialiasing.
        let (width, height) = first.dimensions();
        assert_eq!((width, height), (96, 96));
        let (mut left, mut top, mut right, mut bottom) = (width, height, 0, 0);
        let mut loop_ms = 0;
        for frame in &frames {
            let (num, den) = frame.delay().numer_denom_ms();
            loop_ms += num / den;
            for (x, y, pixel) in frame.buffer().enumerate_pixels() {
                if pixel[3] != 0 {
                    left = left.min(x);
                    top = top.min(y);
                    right = right.max(x + 1);
                    bottom = bottom.max(y + 1);
                }
            }
        }
        assert_eq!(loop_ms, 6400);
        assert!(left > 0 && top > 0 && right < width && bottom < height);
        assert!((right - left).max(bottom - top) >= 92);
        assert!(left.abs_diff(width - right) <= 1 && top.abs_diff(height - bottom) <= 1);

        let modified = still.metadata().unwrap().modified().unwrap();
        assert!(pair.rest_frame.unwrap().scale_milli > 1000);
        let manifest = dir.join(format!("{seed}.json"));
        let mut legacy = pair.clone();
        legacy.rest_frame = None;
        fs::write(&manifest, serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert_eq!(ensure_pair(dir, &seed).unwrap(), pair);
        assert_eq!(published_pair(dir, &manifest).unwrap(), pair);
        assert_eq!(ensure_pair(dir, &seed).unwrap(), pair);
        assert_eq!(still.metadata().unwrap().modified().unwrap(), modified);
        fs::remove_file(&animated).unwrap();
        assert_eq!(ensure_pair(dir, &seed).unwrap(), pair);
        assert_eq!(fs::read(animated).unwrap(), animated_bytes);
    }
}
