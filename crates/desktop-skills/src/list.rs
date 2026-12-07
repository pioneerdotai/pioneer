use crate::catalog::GatewayConnectionState;
use crate::catalog::SkillsCatalogView;
use gpui_kit::component::{
    button::{Button, ButtonVariants},
    menu::{ContextMenuExt, PopupMenu, PopupMenuItem},
    scroll::Scrollbar,
    theme::ActiveTheme,
    *,
};
use gpui_kit::{prelude::*, *};
#[cfg(test)]
use pioneer_client::skills::types::SkillId;
use pioneer_client::skills::types::{SkillListItem, SkillPackId, SkillPackInstallationItem};
use pioneer_client::skills::{
    catalog::SkillManagementProjection, presentation as skill_presentation,
};
use std::collections::HashSet;
use std::rc::Rc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DesktopSkillManagementRow {
    Standalone(SkillListItem),
    Pack {
        pack: SkillPackInstallationItem,
        child_count: usize,
        expanded: bool,
    },
    PackChild(SkillListItem),
}

impl DesktopSkillManagementRow {
    #[cfg(test)]
    fn navigation_target(&self) -> Option<&SkillId> {
        match self {
            Self::Standalone(skill) | Self::PackChild(skill) => Some(&skill.skill_id),
            Self::Pack { .. } => None,
        }
    }
}

fn project_desktop_skill_management_rows(
    management: &SkillManagementProjection,
    expanded_pack_ids: &HashSet<SkillPackId>,
) -> Vec<DesktopSkillManagementRow> {
    let mut rows = management
        .standalone
        .iter()
        .cloned()
        .map(DesktopSkillManagementRow::Standalone)
        .collect::<Vec<_>>();

    for pack_row in &management.packs {
        let expanded = expanded_pack_ids.contains(&pack_row.pack.id);
        rows.push(DesktopSkillManagementRow::Pack {
            pack: pack_row.pack.clone(),
            child_count: pack_row.children.len(),
            expanded,
        });
        if expanded {
            rows.extend(
                pack_row
                    .children
                    .iter()
                    .cloned()
                    .map(DesktopSkillManagementRow::PackChild),
            );
        }
    }
    rows
}

fn skill_pack_context_actions_enabled(is_connected: bool, is_pending: bool) -> bool {
    is_connected && !is_pending
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SkillCountForm {
    One,
    Few,
    Many,
}

fn skill_count_form(count: usize, is_russian: bool) -> SkillCountForm {
    if !is_russian {
        return if count == 1 {
            SkillCountForm::One
        } else {
            SkillCountForm::Many
        };
    }

    let last_two_digits = count % 100;
    if (11..=14).contains(&last_two_digits) {
        return SkillCountForm::Many;
    }

    match count % 10 {
        1 => SkillCountForm::One,
        2..=4 => SkillCountForm::Few,
        _ => SkillCountForm::Many,
    }
}

fn skill_count_label(count: usize) -> String {
    let locale = rust_i18n::locale();
    match skill_count_form(count, &*locale == "ru") {
        SkillCountForm::One => t!("skills.card.skill_count_one", count = count).to_string(),
        SkillCountForm::Few => t!("skills.card.skill_count_few", count = count).to_string(),
        SkillCountForm::Many => t!("skills.card.skill_count_many", count = count).to_string(),
    }
}

fn skill_pack_context_menu(
    menu: PopupMenu,
    pack_id: SkillPackId,
    pack_name: String,
    actions_enabled: bool,
    desktop_entity: WeakEntity<SkillsCatalogView>,
) -> PopupMenu {
    let update_pack_id = pack_id.clone();
    let update_desktop_entity = desktop_entity.clone();
    menu.item(
        PopupMenuItem::new(t!("skills.button.update").to_string())
            .disabled(!actions_enabled)
            .on_click(move |_, window, cx| {
                let _ = update_desktop_entity.update(cx, |view, cx| {
                    view.open_skill_pack_update_dialog(update_pack_id.clone(), window, cx);
                    cx.notify();
                });
            }),
    )
    .item(
        PopupMenuItem::new(t!("skills.button.uninstall").to_string())
            .disabled(!actions_enabled)
            .on_click(move |_, window, cx| {
                let _ = desktop_entity.update(cx, |view, cx| {
                    view.confirm_uninstall_skill_pack(
                        pack_id.clone(),
                        pack_name.clone(),
                        window,
                        cx,
                    );
                    cx.notify();
                });
            }),
    )
}

impl SkillsCatalogView {
    pub(crate) fn render_skills(&self, _window: &Window, cx: &mut Context<Self>) -> AnyElement {
        let desktop_entity = cx.entity().clone();
        let can_manage = self
            .principal_presentation_capabilities()
            .can_manage_capabilities;
        let skills_error = self
            .input
            .skills_error
            .clone()
            .or_else(|| self.presentation_error.clone());
        let management_rows = self.management_rows.clone();
        let connected = self.input.gateway.connection_state == GatewayConnectionState::Connected;
        let install = can_manage.then(|| {
            pioneer_desktop_foundation::catalog_header_install_button(
                "skills-header-install",
                t!("skills.button.install").to_string(),
                !connected,
                cx,
            )
            .tooltip(t!("skills.button.install").to_string())
            .on_click(cx.listener(|view, _, window, cx| {
                view.open_skill_install_dialog(window, cx);
                cx.notify();
            }))
        });

        v_flex()
            .size_full()
            .bg(cx.theme().background)
            .child(pioneer_desktop_foundation::catalog_list_header(
                t!("skills.screen.title").to_string(),
                install,
                t!("skills.button.update").to_string(),
                false,
                cx.listener(|view, _, _, cx| view.refresh_installed_skills(cx)),
            ))
            .child(
                v_flex()
                    .id("skills-scroll")
                    .flex_1()
                    .overflow_hidden()
                    .p_6()
                    .pt_2()
                    .child(
                        v_flex()
                            .w_full()
                            .h_full()
                            .gap_3()
                            .when(self.upload.read(cx).active(), |this| {
                                this.child(self.upload.clone())
                            })
                            .when_some(skills_error, |this, error| {
                                this.child(
                                    h_flex()
                                        .w_full()
                                        .gap_2()
                                        .items_start()
                                        .p_3()
                                        .rounded_md()
                                        .bg(cx.theme().danger.opacity(0.08))
                                        .border_1()
                                        .border_color(cx.theme().danger.opacity(0.25))
                                        .child(
                                            Icon::new(IconName::TriangleAlert)
                                                .size_4()
                                                .text_color(cx.theme().danger),
                                        )
                                        .child(
                                            div()
                                                .text_sm()
                                                .line_height(relative(1.3))
                                                .text_color(cx.theme().danger)
                                                .child(error),
                                        ),
                                )
                            })
                            .when(management_rows.is_empty(), |this| {
                                this.child(
                                    v_flex()
                                        .w_full()
                                        .h_full()
                                        .items_center()
                                        .justify_center()
                                        .gap_4()
                                        .p_8()
                                        .bg(cx.theme().background)
                                        .when(can_manage, |this| {
                                            this.child({
                                                let desktop_entity = desktop_entity.clone();
                                                Button::new("skills-empty-install")
                                                    .text()
                                                    .group("skills-empty-install-btn")
                                                    .on_click(move |_, window, cx| {
                                                        let _ = desktop_entity.update(
                                                            cx,
                                                            |view, cx| {
                                                                view.open_skill_install_dialog(
                                                                    window, cx,
                                                                );
                                                                cx.notify();
                                                            },
                                                        );
                                                    })
                                                    .child({
                                                        let icon_bg = cx.theme().foreground;
                                                        let icon_bg_hover =
                                                            cx.theme().foreground.opacity(0.8);
                                                        div()
                                                            .size_10()
                                                            .rounded_full()
                                                            .bg(icon_bg)
                                                            .group_hover(
                                                                "skills-empty-install-btn",
                                                                move |style| {
                                                                    style.bg(icon_bg_hover)
                                                                },
                                                            )
                                                            .flex()
                                                            .items_center()
                                                            .justify_center()
                                                            .text_color(
                                                                cx.theme().primary_foreground,
                                                            )
                                                            .child(
                                                                Icon::new(IconName::Plus).size_6(),
                                                            )
                                                    })
                                            })
                                        })
                                        .child(
                                            v_flex()
                                                .items_center()
                                                .justify_center()
                                                .gap_1()
                                                .child(
                                                    div().text_base().font_semibold().child(
                                                        t!("skills.empty.title").to_string(),
                                                    ),
                                                )
                                                .child(div().text_sm().opacity(0.6).child(
                                                    t!("skills.empty.description").to_string(),
                                                )),
                                        ),
                                )
                            })
                            .when(!management_rows.is_empty(), |this| {
                                this.child(self.render_skill_management_list(&management_rows))
                            }),
                    ),
            )
            .into_any_element()
    }

    fn render_skill_management_list(&self, rows: &[DesktopSkillManagementRow]) -> AnyElement {
        let items: Vec<_> = rows
            .iter()
            .map(|row| self.rows.get(&row.identity()).cloned())
            .collect();
        let scroll_handle = self.skills_list_state.clone();

        div()
            .w_full()
            .h_full()
            .relative()
            .overflow_hidden()
            .child(
                gpui_kit::list(scroll_handle.clone(), move |ix, _, _| {
                    items
                        .get(ix)
                        .and_then(Option::as_ref)
                        .map(|row| row.clone().into_any_element())
                        .unwrap_or_else(|| div().into_any_element())
                })
                .size_full()
                .with_sizing_behavior(ListSizingBehavior::Auto),
            )
            .child(
                div()
                    .absolute()
                    .top_0()
                    .left_0()
                    .right_0()
                    .bottom_0()
                    .child(Scrollbar::vertical(&scroll_handle)),
            )
            .into_any_element()
    }

    fn render_installed_skill_row(
        skill: &SkillListItem,
        is_pending: bool,
        identity: SharedString,
        desktop_entity: WeakEntity<Self>,
        cx: &mut App,
    ) -> AnyElement {
        v_flex()
            .id(identity)
            .w_full()
            .pb_2p5()
            .cursor_pointer()
            .on_click({
                let desktop_entity = desktop_entity.clone();
                let skill_id = skill.skill_id.clone();
                move |_, _, cx| {
                    let _ = desktop_entity.update(cx, |view, cx| {
                        view.open_skill_from_sidebar(skill_id.clone(), cx);
                        cx.notify();
                    });
                }
            })
            .child(crate::SkillCard::new(skill, cx).pending(is_pending))
            .into_any_element()
    }

    fn render_installed_skill_pack_row(
        pack: &SkillPackInstallationItem,
        child_count: usize,
        expanded: bool,
        is_connected: bool,
        is_pending: bool,
        can_manage: bool,
        identity: SharedString,
        desktop_entity: WeakEntity<Self>,
        cx: &mut App,
    ) -> AnyElement {
        let pack_id = pack.id.clone();
        let context_pack_id = pack.id.clone();
        let context_pack_name = pack.name.clone();
        let context_desktop_entity = desktop_entity.clone();
        let context_actions_enabled = skill_pack_context_actions_enabled(is_connected, is_pending);
        h_flex()
            .id(identity)
            .w_full()
            .pb_2p5()
            .cursor_pointer()
            .on_click(move |_, _, cx| {
                let _ = desktop_entity.update(cx, |view, cx| {
                    view.toggle_skill_pack_expanded(pack_id.clone(), cx);
                });
            })
            .context_menu(move |menu, _, _| {
                if can_manage {
                    skill_pack_context_menu(
                        menu,
                        context_pack_id.clone(),
                        context_pack_name.clone(),
                        context_actions_enabled,
                        context_desktop_entity.clone(),
                    )
                } else {
                    menu
                }
            })
            .child(
                h_flex()
                    .id("skill-pack-card")
                    .w_full()
                    .pt_3()
                    .px_4()
                    .pb_3()
                    .rounded_lg()
                    .border_1()
                    .border_color(cx.theme().border)
                    .bg(cx.theme().background)
                    .hover(|this| this.bg(cx.theme().secondary.opacity(0.45)))
                    .items_center()
                    .justify_between()
                    .child(
                        v_flex()
                            .gap_2()
                            .child(
                                h_flex()
                                    .gap_2()
                                    .child(Icon::new(IconName::Folder).size_3p5())
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .text_sm()
                                            .font_semibold()
                                            .overflow_hidden()
                                            .whitespace_nowrap()
                                            .text_ellipsis()
                                            .child(pack.name.clone()),
                                    ),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .opacity(0.6)
                                    .child(skill_count_label(child_count)),
                            ),
                    )
                    .child(
                        Icon::new(if expanded {
                            IconName::ChevronUp
                        } else {
                            IconName::ChevronDown
                        })
                        .size_4(),
                    ),
            )
            .into_any_element()
    }

    pub(crate) fn source_label(source_kind: &skill_presentation::SkillSourceKind) -> String {
        match source_kind {
            skill_presentation::SkillSourceKind::System => t!("skills.source.system").to_string(),
            skill_presentation::SkillSourceKind::User => t!("skills.source.user").to_string(),
            skill_presentation::SkillSourceKind::Registry => {
                t!("skills.source.registry").to_string()
            }
            skill_presentation::SkillSourceKind::Other(value) => value.clone(),
        }
    }

    pub(crate) fn trust_label(trust_level: &skill_presentation::SkillTrustLevel) -> String {
        match trust_level {
            skill_presentation::SkillTrustLevel::Internal => {
                t!("skills.trust.internal").to_string()
            }
            skill_presentation::SkillTrustLevel::Verified => {
                t!("skills.trust.verified").to_string()
            }
            skill_presentation::SkillTrustLevel::Community => {
                t!("skills.trust.community").to_string()
            }
            skill_presentation::SkillTrustLevel::Untrusted => {
                t!("skills.trust.untrusted").to_string()
            }
            skill_presentation::SkillTrustLevel::Other(value) => value.clone(),
            skill_presentation::SkillTrustLevel::None => String::new(),
        }
    }

    pub(crate) fn status_label(status: &skill_presentation::SkillStatus) -> String {
        crate::SkillCard::status_label(status)
    }

    pub(crate) fn status_color(
        tone: skill_presentation::SkillDiagnosticsTone,
        cx: &mut App,
    ) -> Hsla {
        crate::SkillCard::status_color(tone, cx)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DesktopSkillManagementRow, SkillCountForm, project_desktop_skill_management_rows,
        skill_count_form, skill_pack_context_actions_enabled,
    };
    use pioneer_client::skills::catalog::{SkillManagementProjection, SkillPackManagementRow};
    use pioneer_client::skills::types::{
        SkillHealthSummary, SkillId, SkillInstallState, SkillListItem, SkillPackId,
        SkillPackInstallationItem, SkillPackMembership, SkillPolicyState,
    };
    use std::collections::HashSet;

    fn skill_id(character: char) -> SkillId {
        SkillId::new(character.to_string().repeat(21)).expect("skill id")
    }

    fn pack_id(character: char) -> SkillPackId {
        SkillPackId::new(character.to_string().repeat(21)).expect("pack id")
    }

    fn skill(character: char, pack_id: Option<SkillPackId>) -> SkillListItem {
        SkillListItem {
            plugin_owner: None,
            package_owner: None,
            skill_id: skill_id(character),
            pack: pack_id.map(|pack_id| SkillPackMembership {
                pack_id,
                member_key: "member".to_owned(),
            }),
            owner: None,
            slug: character.to_string(),
            source_kind: "user".to_owned(),
            display_name: character.to_string(),
            description: String::new(),
            version: None,
            fingerprint: "fingerprint".to_owned(),
            trust_level: "community".to_owned(),
            install: SkillInstallState {
                managed: true,
                installed: true,
                lifecycle_editable: true,
                install_path: None,
                updated_at: None,
            },
            policy: SkillPolicyState {
                enabled: true,
                allow_implicit_invocation: true,
                allow_implicit_invocation_editable: true,
            },
            health: SkillHealthSummary {
                status: "ok".to_owned(),
                dependency_failures: Vec::new(),
                security_blocks: Vec::new(),
                validation_issues: Vec::new(),
            },
            status: "active".to_owned(),
            status_reason: None,
        }
    }

    fn pack(id: SkillPackId, name: &str) -> SkillPackInstallationItem {
        SkillPackInstallationItem {
            id,
            name: name.to_owned(),
            source_kind: "user".to_owned(),
            created_at: 1,
            updated_at: 2,
        }
    }

    #[::core::prelude::v1::test]
    fn management_rows_keep_packs_collapsed_and_non_navigating_by_default() {
        let populated_id = pack_id('P');
        let empty_id = pack_id('E');
        let management = SkillManagementProjection {
            standalone: vec![skill('S', None)],
            packs: vec![
                SkillPackManagementRow {
                    pack: pack(populated_id.clone(), "Pack"),
                    children: vec![skill('C', Some(populated_id))],
                    attachable: true,
                },
                SkillPackManagementRow {
                    pack: pack(empty_id, "Empty"),
                    children: Vec::new(),
                    attachable: false,
                },
            ],
        };

        let rows = project_desktop_skill_management_rows(&management, &HashSet::new());

        assert_eq!(rows.len(), 3);
        assert!(rows[0].navigation_target().is_some());
        assert!(rows[1].navigation_target().is_none());
        assert!(rows[2].navigation_target().is_none());
        assert!(matches!(
            rows[2],
            DesktopSkillManagementRow::Pack { child_count: 0, .. }
        ));
    }

    #[::core::prelude::v1::test]
    fn expanding_parent_inserts_navigable_children_inline() {
        let populated_id = pack_id('P');
        let child = skill('C', Some(populated_id.clone()));
        let management = SkillManagementProjection {
            standalone: Vec::new(),
            packs: vec![SkillPackManagementRow {
                pack: pack(populated_id.clone(), "Pack"),
                children: vec![child.clone()],
                attachable: true,
            }],
        };
        let rows =
            project_desktop_skill_management_rows(&management, &HashSet::from([populated_id]));

        assert_eq!(rows.len(), 2);
        assert!(rows[0].navigation_target().is_none());
        assert_eq!(rows[1].navigation_target(), Some(&child.skill_id));
        assert!(matches!(rows[1], DesktopSkillManagementRow::PackChild(_)));
    }

    #[::core::prelude::v1::test]
    fn pack_context_actions_require_connection_and_no_pending_operation() {
        assert!(skill_pack_context_actions_enabled(true, false));
        assert!(!skill_pack_context_actions_enabled(false, false));
        assert!(!skill_pack_context_actions_enabled(true, true));
    }

    #[::core::prelude::v1::test]
    fn pack_skill_count_uses_russian_plural_forms() {
        assert_eq!(skill_count_form(1, true), SkillCountForm::One);
        assert_eq!(skill_count_form(2, true), SkillCountForm::Few);
        assert_eq!(skill_count_form(5, true), SkillCountForm::Many);
        assert_eq!(skill_count_form(10, true), SkillCountForm::Many);
        assert_eq!(skill_count_form(11, true), SkillCountForm::Many);
        assert_eq!(skill_count_form(15, true), SkillCountForm::Many);
        assert_eq!(skill_count_form(21, true), SkillCountForm::One);
        assert_eq!(skill_count_form(22, true), SkillCountForm::Few);
        assert_eq!(skill_count_form(25, true), SkillCountForm::Many);
    }
}

use std::sync::Arc;
impl DesktopSkillManagementRow {
    fn identity(&self) -> String {
        match self {
            Self::Standalone(skill) => format!("skill:{}", skill.skill_id),
            Self::Pack { pack, .. } => format!("pack:{}", pack.id),
            Self::PackChild(skill) => format!(
                "pack:{:?}:skill:{}",
                skill.pack.as_ref().map(|p| &p.pack_id),
                skill.skill_id
            ),
        }
    }
}
pub(crate) struct SkillManagementRowView {
    row: Arc<DesktopSkillManagementRow>,
    pending: bool,
    connected: bool,
    can_manage: bool,
    owner: WeakEntity<SkillsCatalogView>,
    identity: SharedString,
}
impl Render for SkillManagementRowView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        match &*self.row {
            DesktopSkillManagementRow::Standalone(skill)
            | DesktopSkillManagementRow::PackChild(skill) => {
                SkillsCatalogView::render_installed_skill_row(
                    skill,
                    self.pending,
                    self.identity.clone(),
                    self.owner.clone(),
                    cx,
                )
            }
            DesktopSkillManagementRow::Pack {
                pack,
                child_count,
                expanded,
            } => SkillsCatalogView::render_installed_skill_pack_row(
                pack,
                *child_count,
                *expanded,
                self.connected,
                self.pending,
                self.can_manage,
                self.identity.clone(),
                self.owner.clone(),
                cx,
            ),
        }
    }
}
impl SkillsCatalogView {
    pub(crate) fn sync_rows(&mut self, cx: &mut Context<Self>) -> bool {
        let rows = project_desktop_skill_management_rows(
            &self.input.skills_management,
            &self.skills_expanded_pack_ids,
        );
        let structure_changed = !self
            .management_rows
            .iter()
            .map(DesktopSkillManagementRow::identity)
            .eq(rows.iter().map(DesktopSkillManagementRow::identity));
        let previous_ids: Vec<_> = self
            .management_rows
            .iter()
            .map(DesktopSkillManagementRow::identity)
            .collect();
        let next_ids: Vec<_> = rows
            .iter()
            .map(DesktopSkillManagementRow::identity)
            .collect();
        pioneer_desktop_foundation::reconcile_catalog_list(
            &self.skills_list_state,
            &previous_ids,
            &next_ids,
        );
        self.rows
            .retain(|id, _| rows.iter().any(|row| &row.identity() == id));
        for (ix, row) in rows.iter().enumerate() {
            let id = row.identity();
            let pending = match row {
                DesktopSkillManagementRow::Standalone(skill)
                | DesktopSkillManagementRow::PackChild(skill) => {
                    self.input.is_skill_pending(&skill.skill_id)
                }
                DesktopSkillManagementRow::Pack { pack, .. } => {
                    self.input.is_skill_pack_pending(&pack.id)
                }
            };
            let connected =
                self.input.gateway.connection_state == GatewayConnectionState::Connected;
            let can_manage = self
                .principal_presentation_capabilities()
                .can_manage_capabilities;
            if let Some(entity) = self.rows.get(&id) {
                entity.update(cx, |view, cx| {
                    if *view.row != *row
                        || view.pending != pending
                        || view.connected != connected
                        || view.can_manage != can_manage
                    {
                        view.row = Arc::new(row.clone());
                        view.pending = pending;
                        view.connected = connected;
                        view.can_manage = can_manage;
                        self.skills_list_state.remeasure_items(ix..ix + 1);
                        cx.notify();
                    }
                });
            } else {
                let owner = cx.weak_entity();
                let identity = self.ui_id(&id, "catalog-row");
                let entity = cx.new(|_| SkillManagementRowView {
                    row: Arc::new(row.clone()),
                    pending,
                    connected,
                    can_manage,
                    owner,
                    identity,
                });
                self.rows.insert(id, entity);
            }
        }
        self.management_rows = Rc::new(rows);
        structure_changed
    }
}
