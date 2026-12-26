use gpui_kit::component::{Icon, IconNamed};
use gpui_kit::{AssetSource, IntoElement, Result, SharedString, prelude::*};
use rust_embed::RustEmbed;
use std::borrow::Cow;

#[derive(RustEmbed)]
#[folder = "assets"]
#[include = "app-icon-1024.png"]
#[include = "dino-dark.webp"]
#[include = "dino-light.webp"]
#[include = "icons/**/*.svg"]
#[include = "logos/**/*.svg"]
struct PioneerAssets;

gpui_kit::assets::icon_assets!(
    AppPanelAssets,
    [
        ArrowLeftRight,
        ClipboardPaste,
        GripVertical,
        Laptop,
        Link2,
        Server,
        Terminal,
        WifiOff,
        Ellipsis,
        Maximize2,
        Minimize2,
        X,
        Mic,
        MicOff,
        PhoneOff,
        UserRound,
        Video,
        VideoOff,
        Bot,
        Tags,
        Wrench,
        CodeXml,
        Workflow,
        MessageCircleQuestionMark,
        MessageSquare,
        MessageSquareText,
        KeyRound,
        MousePointerClick,
        RefreshCw,
        Circle,
        ToggleRight,
        FingerprintPattern,
        Paperclip,
        ArrowRightLeft,
        Database,
        Split,
        Columns3,
        ListRestart,
        Repeat2,
        Timer,
        CalendarClock,
        CircleCheckBig,
        OctagonAlert,
        RotateCcwClock,
        Route,
        Cable,
        MousePointer2,
        Hand,
        Minus,
        Plus,
        Maximize,
        ArrowDown,
        ArrowDownToLine,
        Flag,
        ArrowUpRight,
        ArrowRight,
        Headset,
        PackageSearch,
        LockKeyhole,
        Layers2,
        ChevronsUpDown,
        ChevronUp,
        Clock3,
        TextAlignStart,
        FileText,
        Hash,
        Scan,
        ChevronDown,
        ChevronRight
    ]
);

/// Asset source that serves Pioneer's custom icons,
/// falling back to GPUI Kit's bundled assets for built-in icons.
pub struct PioneerAssetsSource;

impl AssetSource for PioneerAssetsSource {
    fn load(&self, path: &str) -> Result<Option<Cow<'static, [u8]>>> {
        if path.is_empty() {
            return Ok(None);
        }

        if let Some(file) = PioneerAssets::get(path) {
            return Ok(Some(file.data));
        }

        if let Some(data) = AppPanelAssets.load(path)? {
            return Ok(Some(data));
        }

        gpui_kit::assets::Assets.load(path)
    }

    fn list(&self, path: &str) -> Result<Vec<SharedString>> {
        let mut items: Vec<SharedString> = PioneerAssets::iter()
            .filter(|p| p.starts_with(path))
            .map(|p| p.into())
            .collect();

        items.extend(AppPanelAssets.list(path)?);

        if let Ok(mut base_items) = gpui_kit::assets::Assets.list(path) {
            items.append(&mut base_items);
        }

        Ok(items)
    }
}

#[derive(IntoElement, Clone)]
pub enum PioneerIconName {
    Bolt,
    FolderTree,
    LayoutGridCircles,
    Mcp,
    Plugin,
    Users,
    Zap,
}

impl IconNamed for PioneerIconName {
    fn path(self) -> SharedString {
        match self {
            Self::Bolt => "icons/bolt.svg",
            Self::FolderTree => "icons/folder-tree.svg",
            Self::LayoutGridCircles => "icons/layout-grid-circles.svg",
            Self::Mcp => "icons/mcp.svg",
            Self::Plugin => "icons/box.svg",
            Self::Users => "icons/users.svg",
            Self::Zap => "icons/zap.svg",
        }
        .into()
    }
}

impl RenderOnce for PioneerIconName {
    fn render(self, _: &mut gpui_kit::Window, _: &mut gpui_kit::App) -> impl IntoElement {
        Icon::new(self)
    }
}

#[cfg(test)]
mod tests {
    use super::PioneerAssetsSource;
    use crate::file_opener::FILE_OPENER_CANDIDATES;
    use gpui_kit::AssetSource as _;

    #[test]
    fn serves_running_turn_dino_assets() {
        let assets = PioneerAssetsSource;
        assert!(assets.load("dino-dark.webp").unwrap().is_some());
        assert!(assets.load("dino-light.webp").unwrap().is_some());
    }

    #[test]
    fn serves_timeline_link_icon() {
        assert!(
            PioneerAssetsSource
                .load("icons/globe.svg")
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn serves_every_call_window_icon() {
        for icon in [
            "ellipsis",
            "mic",
            "mic-off",
            "phone-off",
            "user-round",
            "users",
            "video",
            "video-off",
            "x",
        ] {
            let path = format!("icons/{icon}.svg");
            let svg = PioneerAssetsSource.load(&path).unwrap().expect(&path);
            assert!(svg.windows(4).any(|prefix| prefix == b"<svg"), "{path}");
        }
    }

    #[test]
    fn serves_every_file_opener_logo() {
        let assets = PioneerAssetsSource;
        for opener in FILE_OPENER_CANDIDATES {
            let Some(path) = opener.logo_path() else {
                continue;
            };
            assert!(assets.load(path).unwrap().is_some(), "missing logo: {path}");
        }

        for path in [
            "logos/editors/finder.svg",
            "logos/editors/explorer.svg",
            "logos/editors/files.svg",
        ] {
            assert!(assets.load(path).unwrap().is_some(), "missing logo: {path}");
        }
    }
}
