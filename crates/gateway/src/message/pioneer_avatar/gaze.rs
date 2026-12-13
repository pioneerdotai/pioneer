//! DiceBear Gaze (CC0). Native image views do not run SVG CSS animations.
//! Resolve one character, then sample Gaze's own tracks into lossless WebP.
use anyhow::{Context, Result, ensure};
use dicebear_core::{Avatar, Style};
use image::{ExtendedColorType, codecs::webp::WebPEncoder};
use resvg::{tiny_skia, usvg};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, sync::LazyLock};

const EDGE: u32 = 96;
// Preserve a fully transparent pixel at the edge after antialiasing.
const PADDING: f32 = 1.5;
const LOOP_MS: u32 = 6400;
const STEP_MS: u32 = 60;

#[derive(Deserialize)]
struct Keyframe {
    at: f32,
    value: f32,
}

#[derive(Deserialize)]
struct Track {
    keyframes: Vec<Keyframe>,
}

#[derive(Deserialize)]
struct Motion {
    duration: f32,
    easing: Option<String>,
    tracks: HashMap<String, Track>,
}

impl Motion {
    fn sample(&self, track: &str, ms: u32) -> f32 {
        let keys = &self.tracks[track].keyframes;
        let at = ms as f32 / (10. * self.duration);
        for pair in keys.windows(2) {
            let (a, b) = (&pair[0], &pair[1]);
            if at <= b.at {
                let t = (at - a.at) / (b.at - a.at);
                let t = match self.easing.as_deref() {
                    Some("easeInOut") => t * t * (3. - 2. * t),
                    Some("easeOut") => 1. - (1. - t).powi(2),
                    _ => t,
                };
                return a.value + t * (b.value - a.value);
            }
        }
        keys.last().unwrap().value
    }
}

struct Gaze {
    style: Style,
    motions: HashMap<String, Motion>,
}

impl Gaze {
    fn new() -> Result<Self> {
        // All variants in this pinned style share the same three timelines.
        // Tag the authored groups before DiceBear chooses shape and eye variants.
        fn tag(node: &mut Value, motions: &mut HashMap<String, Motion>) -> Result<()> {
            if let Some(animation) = node.get("animations").and_then(|a| a.get(0)) {
                let name = animation["name"].as_str().unwrap().to_owned();
                motions.insert(name.clone(), serde_json::from_value(animation.clone())?);
                node["attributes"]["class"] = Value::String(name);
            }
            match node {
                Value::Object(map) => {
                    for child in map.values_mut() {
                        tag(child, motions)?;
                    }
                }
                Value::Array(items) => {
                    for child in items {
                        tag(child, motions)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }
        let mut definition = serde_json::from_str(dicebear_styles::GAZE)?;
        let mut motions = HashMap::new();
        tag(&mut definition, &mut motions)?;
        Ok(Self {
            style: Style::from_value(definition)?,
            motions,
        })
    }

    fn frame(&self, svg: &str, ms: u32) -> String {
        let hop = &self.motions["hop"];
        let look = &self.motions["look"];
        let (x, y) = (look.sample("translateX", ms), look.sample("translateY", ms));
        let (sx, sy) = (hop.sample("scaleX", ms), hop.sample("scaleY", ms));
        let top = 88. + hop.sample("translateY", ms);
        let blink = self.motions["blink"].sample("scaleY", ms);
        // Local coordinates of the body baseline (100x100) and eye center (16x16).
        svg.replace(
            r#"class="hop""#,
            &format!(r#"transform="translate(50 {top}) scale({sx} {sy}) translate(-50 -88)""#),
        )
        .replace(
            r#"class="look""#,
            &format!(r#"transform="translate({x} {y})""#),
        )
        .replace(
            r#"class="blink""#,
            &format!(r#"transform="translate(0 8) scale(1 {blink}) translate(0 -8)""#),
        )
    }
}

// Gaze uses solid vector shapes. Their transformed bounds include the body,
// eyes and strokes, even when a jump extends beyond the original viewBox.
// A single transform preserves the motion and keeps frame zero aligned.
fn framing(poses: &[(usvg::Tree, u32)]) -> Result<tiny_skia::Transform> {
    let mut bounds = poses
        .iter()
        .map(|(tree, _)| tree.root().abs_stroke_bounding_box());
    let first = bounds.next().context("Gaze animation has no frames")?;
    let union = bounds
        .try_fold(first, |area, frame| area.join(&frame))
        .context("invalid Gaze animation bounds")?;
    ensure!(!union.is_empty(), "empty Gaze animation bounds");

    let edge = EDGE as f32;
    let scale = (edge - 2. * PADDING) / union.width().max(union.height());
    let x = (edge - scale * (union.left() + union.right())) * 0.5;
    let y = (edge - scale * (union.top() + union.bottom())) * 0.5;
    Ok(tiny_skia::Transform::from_scale(scale, scale).post_translate(x, y))
}

fn encode(tree: &usvg::Tree, transform: tiny_skia::Transform) -> Result<Vec<u8>> {
    let mut pixmap = tiny_skia::Pixmap::new(EDGE, EDGE).unwrap();
    resvg::render(tree, transform, &mut pixmap.as_mut());
    let rgba = pixmap
        .pixels()
        .iter()
        .flat_map(|pixel| {
            let c = pixel.demultiply();
            [c.red(), c.green(), c.blue(), c.alpha()]
        })
        .collect::<Vec<_>>();
    let mut webp = Vec::new();
    WebPEncoder::new_lossless(&mut webp).encode(&rgba, EDGE, EDGE, ExtendedColorType::Rgba8)?;
    Ok(webp)
}

// image encodes standalone VP8L frames. Use full-canvas, no-blend ANMF chunks
// so that moving a translucent edge also clears the previous frame.
fn animation(frames: &[(Vec<u8>, u32)]) -> Result<Vec<u8>> {
    let mut out = b"RIFF\0\0\0\0WEBPVP8X\x0a\0\0\0\x12\0\0\0".to_vec();
    let edge = &(EDGE - 1).to_le_bytes()[..3];
    out.extend_from_slice(edge);
    out.extend_from_slice(edge);
    out.extend_from_slice(b"ANIM\x06\0\0\0\0\0\0\0\0\0");
    for (webp, duration) in frames {
        ensure!(
            webp.get(12..16) == Some(b"VP8L"),
            "expected a lossless WebP frame"
        );
        let payload = &webp[12..];
        out.extend_from_slice(b"ANMF");
        out.extend_from_slice(&(16 + payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&[0; 6]);
        out.extend_from_slice(edge);
        out.extend_from_slice(edge);
        out.extend_from_slice(&duration.to_le_bytes()[..3]);
        out.push(2);
        out.extend_from_slice(payload);
    }
    let size = (out.len() - 8) as u32;
    out[4..8].copy_from_slice(&size.to_le_bytes());
    Ok(out)
}

pub(super) fn render(seed: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    static GAZE: LazyLock<Result<Gaze>> = LazyLock::new(Gaze::new);
    let gaze = GAZE.as_ref().map_err(|e| anyhow::anyhow!("{e}"))?;
    let avatar = Avatar::new(&gaze.style, json!({"seed": seed, "animation": false}))?;
    let options = usvg::Options::default();
    let mut poses: Vec<(usvg::Tree, u32)> = Vec::new();
    let mut previous = String::new();
    // Hold still poses without rendering repeated frames, including the resting
    // tail of the shorter blink and hop tracks. 60 ms captures the 4.2 s blink.
    for ms in (0..LOOP_MS).step_by(STEP_MS as usize) {
        let svg = gaze.frame(avatar.to_svg(), ms);
        let duration = STEP_MS.min(LOOP_MS - ms);
        if previous == svg
            && let Some((_, hold)) = poses.last_mut()
        {
            *hold += duration;
            continue;
        }
        poses.push((usvg::Tree::from_str(&svg, &options)?, duration));
        previous = svg;
    }
    ensure!(poses.len() > 1, "Gaze animation groups missing");
    let transform = framing(&poses)?;
    let mut frames = Vec::with_capacity(poses.len());
    for (tree, duration) in poses {
        frames.push((encode(&tree, transform)?, duration));
    }
    let animated = animation(&frames)?;
    Ok((frames.swap_remove(0).0, animated))
}
