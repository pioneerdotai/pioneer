use gpui_kit::{
    App, Asset, Div, ImageCacheError, ImageSource, ImgResourceLoader, IntoElement, ParentElement,
    Pixels, RenderImage, RenderOnce, Resource, SharedString, Styled, Window,
    component::{Sizable, avatar::Avatar},
    div,
    prelude::FluentBuilder,
    relative,
};
use image::{Frame, RgbaImage, imageops};
use pioneer_client::avatars::PioneerAvatarFrame;
use std::{path::Path, sync::Arc};

/// The parent keeps the normal avatar size. Only the WebP extends outside it,
/// with the same origin for the still and every frame of the animation.
pub fn pioneer_avatar_slot(
    image: impl IntoElement + Styled,
    frame: Option<PioneerAvatarFrame>,
) -> Div {
    let image = match frame {
        Some(frame) => image
            .size(relative(f32::from(frame.scale_milli) / 1000.))
            .ml(relative(f32::from(frame.offset_x_milli) / 1000.))
            .mt(relative(f32::from(frame.offset_y_milli) / 1000.)),
        None => image.size_full(),
    };
    div()
        .flex()
        .flex_none()
        .items_start()
        .child(image.flex_none())
}

/// GPUI's linear texture sampler misses fine features when drawing a 1024px
/// mark at a few dozen pixels. Filter once per immutable path and device size
/// on GPUI's background asset executor, before uploading the sprite.
struct AgentAvatarAsset;

impl Asset for AgentAvatarAsset {
    type Source = (Arc<Path>, u32);
    type Output = Result<Arc<RenderImage>, ImageCacheError>;

    fn load(
        (path, edge): Self::Source,
        cx: &mut App,
    ) -> impl Future<Output = Self::Output> + Send + 'static {
        let load = ImgResourceLoader::load(Resource::Path(path), cx);
        async move {
            let original = load.await?;
            let size = original.size(0);
            let width = u32::from(size.width);
            if original.frame_count() != 1 || size.width != size.height || width <= edge {
                return Ok(original);
            }
            let Some(bytes) = original.as_bytes(0) else {
                return Ok(original);
            };
            // GPUI uses straight BGRA. The filter treats all three color
            // channels identically, so keep their original ordering.
            let Some(buffer) = RgbaImage::from_raw(width, width, bytes.to_vec()) else {
                return Ok(original);
            };
            let filtered = resize_mark(buffer, edge);
            Ok(Arc::new(RenderImage::new(vec![Frame::new(filtered)])))
        }
    }
}

fn resize_mark(mut pixels: RgbaImage, edge: u32) -> RgbaImage {
    // Weight color by coverage so transparent texels cannot tint edges.
    for pixel in pixels.chunks_exact_mut(4) {
        let alpha = u16::from(pixel[3]);
        for channel in &mut pixel[..3] {
            *channel = ((u16::from(*channel) * alpha + 127) / 255) as u8;
        }
    }
    let mut result = imageops::resize(&pixels, edge, edge, imageops::FilterType::Lanczos3);
    for pixel in result.chunks_exact_mut(4) {
        let alpha = u16::from(pixel[3]);
        for channel in &mut pixel[..3] {
            *channel = if alpha == 0 {
                0
            } else {
                ((u16::from(*channel) * 255 + alpha / 2) / alpha).min(255) as u8
            };
        }
    }
    result
}

/// Value adapter that applies authenticated avatar output to a caller-owned
/// stock `Avatar` configuration. Images keep their alpha without a tinted backdrop;
/// initials retain the stock fallback appearance.
#[derive(IntoElement)]
pub struct AvatarSurface {
    avatar: Avatar,
    source: Option<ImageSource>,
    fallback_name: Option<SharedString>,
}

impl AvatarSurface {
    /// Use the same physical size for the rendered agent mark and its layout.
    pub fn agent(path: impl Into<Arc<Path>>, size: Pixels) -> Self {
        let path = path.into();
        let image = ImageSource::Custom(Arc::new(move |window, cx| {
            let edge = (f32::from(size) * window.scale_factor()).round().max(1.) as u32;
            window.use_asset::<AgentAvatarAsset>(&(path.clone(), edge), cx)
        }));
        Self::new(Avatar::new().with_size(size).border_0()).source(image)
    }

    pub fn new(avatar: Avatar) -> Self {
        Self {
            avatar,
            source: None,
            fallback_name: None,
        }
    }

    pub fn source(mut self, source: impl Into<ImageSource>) -> Self {
        self.source = Some(source.into());
        self
    }

    pub fn fallback_name(mut self, name: impl Into<SharedString>) -> Self {
        self.fallback_name = Some(name.into());
        self
    }
}

impl RenderOnce for AvatarSurface {
    fn render(self, _: &mut Window, _: &mut App) -> impl IntoElement {
        crate::ImageSurface::for_avatar(
            self.avatar
                .when_some(self.fallback_name, |avatar, name| avatar.name(name)),
        )
        .when_some(self.source, |image, source| image.source(source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::Rgba;

    #[test]
    fn downsampling_preserves_coverage_and_ignores_hidden_color() {
        // A one-pixel alternating pattern should become a smooth, half-covered
        // mark even when the transparent pixels carry the opposite color.
        let source = RgbaImage::from_fn(256, 256, |x, y| {
            if (x + y) % 2 == 0 {
                Rgba([255, 0, 0, 255])
            } else {
                Rgba([0, 0, 255, 0])
            }
        });
        for edge in [32, 64] {
            let image = resize_mark(source.clone(), edge);
            assert_eq!(image.dimensions(), (edge, edge));
            for pixel in image.pixels() {
                assert_eq!(&pixel.0[..3], &[255, 0, 0]);
                assert!((120..=135).contains(&pixel[3]));
            }
        }
    }
}
