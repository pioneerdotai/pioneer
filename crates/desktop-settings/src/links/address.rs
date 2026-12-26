use super::{InputState, SavedAddress};
use gpui_kit::component::{
    IndexPath,
    list::{ListDelegate, ListItem, ListState},
};
use gpui_kit::{App, Context, Entity, ParentElement, SharedString, Styled, Task, Window, div};

/// The input owns focus, popup placement and navigation. Only the saved
/// addresses participate in the search, so pasted invitations stay local.
pub(super) struct AddressSuggestions {
    input: Entity<InputState>,
    saved: Vec<SavedAddress>,
    matches: Vec<usize>,
    selected: Option<IndexPath>,
}

impl AddressSuggestions {
    pub(super) fn new(input: Entity<InputState>, saved: &[SavedAddress]) -> Self {
        Self {
            input,
            saved: saved.to_vec(),
            matches: Vec::new(),
            selected: None,
        }
    }

    fn item(&self, ix: IndexPath) -> Option<&SavedAddress> {
        self.saved.get(*self.matches.get(ix.row)?)
    }
}

impl ListDelegate for AddressSuggestions {
    type Item = ListItem;

    fn perform_search(
        &mut self,
        query: &str,
        _: &mut Window,
        _: &mut Context<ListState<Self>>,
    ) -> Task<()> {
        let query = query.to_lowercase();
        self.matches.clear();
        for (i, item) in self.saved.iter().enumerate() {
            let address = item.address.to_lowercase();
            if address != query
                && (address.contains(&query) || item.name.to_lowercase().contains(&query))
            {
                self.matches.push(i);
            }
        }
        Task::ready(())
    }

    fn items_count(&self, _: usize, _: &App) -> usize {
        self.matches.len()
    }

    fn item_accessibility_label(&self, ix: IndexPath, _: &App) -> Option<SharedString> {
        let item = self.item(ix)?;
        Some(format!("{}  ·  {}", item.name, item.address).into())
    }

    fn render_item(
        &mut self,
        ix: IndexPath,
        _: &mut Window,
        cx: &mut Context<ListState<Self>>,
    ) -> Option<ListItem> {
        let label = self.item_accessibility_label(ix, cx)?;
        Some(ListItem::new(ix.row).child(div().truncate().child(label)))
    }

    fn set_selected_index(
        &mut self,
        ix: Option<IndexPath>,
        _: &mut Window,
        _: &mut Context<ListState<Self>>,
    ) {
        self.selected = ix;
    }

    fn confirm(&mut self, _: bool, window: &mut Window, cx: &mut Context<ListState<Self>>) {
        if let Some(item) = self.selected.and_then(|ix| self.item(ix)) {
            self.input.update(cx, |input, cx| {
                input.replace_all(item.address.clone(), window, cx);
            });
        }
    }
}
