use crate::screen::{
    SETTINGS_CONTENT_ACCOUNT_NODE_ID, SETTINGS_CONTENT_GENERAL_NODE_ID,
    SETTINGS_CONTENT_LINKS_NODE_ID, SETTINGS_CONTENT_MEMORY_NODE_ID,
    SETTINGS_CONTENT_SELF_IMPROVEMENT_NODE_ID,
};
use crate::screen::{SettingsContentView, SettingsSidebarView};
use gpui_kit::component::{button::*, list::ListItem, theme::ActiveTheme, tree::tree, *};
use gpui_kit::{ClickEvent, prelude::*, *};

const TREE_ROW_HEIGHT_PX: f32 = 32.0;
const TREE_ROW_CONTENT_HEIGHT_PX: f32 = 28.0;
const TREE_ROW_CONTENT_PADDING_X_PX: f32 = 8.0;

enum SettingsSidebarNodeKey {
    Content(SettingsContentView),
    Unknown,
}

impl SettingsSidebarView {
    pub(crate) fn render_settings_sidebar(&self, cx: &mut Context<Self>) -> AnyElement {
        let settings_tree_state = self.settings_tree_state.clone();

        let desktop_entity = cx.entity().clone();

        let active_route = self.route;
        let tree_view = tree(&settings_tree_state, move |_ix, entry, _, window, cx| {
            let item_id = entry.item().id.as_ref();

            match parse_settings_sidebar_node_key(item_id) {
                SettingsSidebarNodeKey::Content(content_view) => {
                    let label = settings_sidebar_content_label(content_view);
                    let open_listener = window.listener_for(
                        &desktop_entity,
                        move |view, _: &ClickEvent, _window, cx| {
                            view.open_settings_content_from_sidebar(content_view, cx);
                            cx.notify();
                        },
                    );

                    ListItem::new((
                        ElementId::Name("settings-tree-row".into()),
                        entry.item().id.clone(),
                    ))
                    .separator()
                    .h(px(TREE_ROW_HEIGHT_PX))
                    .px_0()
                    .py_0()
                    .child(
                        Button::new(SharedString::from(item_id.to_owned()))
                            .ghost()
                            .w_full()
                            .h(px(TREE_ROW_CONTENT_HEIGHT_PX))
                            .justify_start()
                            .pl(px(TREE_ROW_CONTENT_PADDING_X_PX))
                            .pr(px(TREE_ROW_CONTENT_PADDING_X_PX))
                            .selected(active_route == content_view)
                            .when(active_route == content_view, |button| {
                                button.bg(cx.theme().sidebar_accent)
                            })
                            .accessibility_label(label.clone())
                            .child(h_flex().w_full().child(div().text_sm().child(label)))
                            .on_click(open_listener),
                    )
                }
                SettingsSidebarNodeKey::Unknown => ListItem::new((
                    ElementId::Name("settings-tree-row".into()),
                    entry.item().id.clone(),
                ))
                .separator()
                .h(px(TREE_ROW_HEIGHT_PX))
                .px_2()
                .py_0(),
            }
        });

        v_flex()
            .size_full()
            .bg(cx.theme().sidebar)
            .p_0()
            .child(
                v_flex().size_full().pt_4().child(
                    v_flex()
                        .size_full()
                        .child(div().size_full().px_2().child(tree_view)),
                ),
            )
            .into_any_element()
    }
}

fn parse_settings_sidebar_node_key(value: &str) -> SettingsSidebarNodeKey {
    if value == SETTINGS_CONTENT_GENERAL_NODE_ID {
        return SettingsSidebarNodeKey::Content(SettingsContentView::General);
    }
    if value == SETTINGS_CONTENT_ACCOUNT_NODE_ID {
        return SettingsSidebarNodeKey::Content(SettingsContentView::Account);
    }
    if value == SETTINGS_CONTENT_LINKS_NODE_ID {
        return SettingsSidebarNodeKey::Content(SettingsContentView::LinkedGateways);
    }
    if value == SETTINGS_CONTENT_MEMORY_NODE_ID {
        return SettingsSidebarNodeKey::Content(SettingsContentView::Memory);
    }
    if value == SETTINGS_CONTENT_SELF_IMPROVEMENT_NODE_ID {
        return SettingsSidebarNodeKey::Content(SettingsContentView::SelfImprovement);
    }

    SettingsSidebarNodeKey::Unknown
}

fn settings_sidebar_content_label(content_view: SettingsContentView) -> String {
    match content_view {
        SettingsContentView::General => t!("settings.sidebar.general").to_string(),
        SettingsContentView::Account => t!("settings.sidebar.account").to_string(),
        SettingsContentView::LinkedGateways => t!("links.title").to_string(),
        SettingsContentView::Memory => t!("settings.sidebar.memory").to_string(),
        SettingsContentView::SelfImprovement => t!("settings.sidebar.self_improvement").to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[::core::prelude::v1::test]
    fn self_improvement_has_a_dedicated_sidebar_node() {
        assert!(matches!(
            parse_settings_sidebar_node_key(SETTINGS_CONTENT_SELF_IMPROVEMENT_NODE_ID),
            SettingsSidebarNodeKey::Content(SettingsContentView::SelfImprovement)
        ));
    }

    #[::core::prelude::v1::test]
    fn account_has_a_dedicated_sidebar_node() {
        assert!(matches!(
            parse_settings_sidebar_node_key(SETTINGS_CONTENT_ACCOUNT_NODE_ID),
            SettingsSidebarNodeKey::Content(SettingsContentView::Account)
        ));
    }
}
