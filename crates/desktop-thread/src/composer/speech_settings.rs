use super::ComposerView;
use crate::model_picker::composer_settings_dialog;
use gpui_kit::{
    component::{
        WindowExt,
        form::{field, v_form},
        v_flex,
    },
    prelude::*,
    *,
};
use pioneer_client::{
    composer::{
        model_display::ComposerModelDisplayPublication, state_machine::ComposerDomainAction,
        store::ComposerPublication,
    },
    timeline::types::ThreadMode,
};
use pioneer_desktop_foundation::SearchablePicker;
use std::{cell::RefCell, rc::Rc};

fn speech_selection(
    input: &ComposerPublication,
) -> Option<(&ComposerModelDisplayPublication, &str)> {
    let domain = input.domain();
    let display = input.model_display()?;
    if !input.selected_provider_ready()
        || domain.selected_mode != ThreadMode::Speech
        || display.identity.thread_id != input.thread_id()
        || display.identity.draft_id != input.draft_id()
        || domain.selected_provider.as_ref() != Some(&display.key.provider)
        || domain.selected_model.as_ref() != Some(&display.key.model)
    {
        return None;
    }
    let voice = domain
        .selected_speech_voice
        .as_ref()
        .filter(|voice| display.speech_voices.contains(voice))
        .or_else(|| display.speech_voices.first())?;
    Some((display, voice))
}

impl ComposerView {
    pub(super) fn speech_voice_picker(&self, cx: &mut Context<Self>) -> Option<AnyElement> {
        let (_, voice) = speech_selection(self.composer_input.as_deref()?)?;
        Some(
            self.composer_picker_button("speech-voice", voice.to_owned(), None, false, 150., cx)
                .on_click(cx.listener(|view, _, window, cx| view.open_speech_settings(window, cx)))
                .into_any_element(),
        )
    }

    fn open_speech_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.composer_picker_available() || self.speech_settings_dialog.is_some() {
            return;
        }
        let Some((display, voice)) = self.composer_input.as_deref().and_then(speech_selection)
        else {
            return;
        };
        let identity = display.identity.clone();
        let model = display.key.clone();
        let pending = Rc::new(RefCell::new(voice.to_owned()));
        let picker = SearchablePicker::new(
            "speech-voice",
            display.speech_voices.clone(),
            t!("chat.composer.speech.search").to_string(),
            t!("chat.composer.speech.empty").to_string(),
            window,
            cx,
        );
        let owner = cx.weak_entity();
        self.speech_settings_dialog = Some(window.open_dialog(cx, move |dialog, _, _| {
            let selection = pending.clone();
            let voice = picker.render(pending.borrow().clone(), move |voice, _| {
                *selection.borrow_mut() = voice;
            });
            let save = owner.clone();
            let closed = owner.clone();
            let pending = pending.clone();
            let identity = identity.clone();
            let model = model.clone();
            composer_settings_dialog(
                dialog,
                t!("chat.composer.speech.title").to_string(),
                move |cx| {
                    let _ = save.update(cx, |view, cx| {
                        let voice = pending.borrow().clone();
                        let latest = view.client.composer_snapshot(&view.composer_key);
                        if view.composer_picker_available()
                            && latest.as_deref().and_then(speech_selection).is_some_and(
                                |(display, _)| {
                                    display.identity == identity
                                        && display.key == model
                                        && display.speech_voices.contains(&voice)
                                },
                            )
                        {
                            view.composer_domain_intent(ComposerDomainAction::SetSpeechVoice {
                                voice,
                            });
                            cx.notify();
                        }
                    });
                },
                move |cx| {
                    let _ = closed.update(cx, |view, _| view.speech_settings_dialog = None);
                },
            )
            .child(
                v_flex().w_full().pt_4().pb_5().child(
                    v_form().child(
                        field()
                            .label(t!("chat.composer.speech.voice").to_string())
                            .child(voice),
                    ),
                ),
            )
        }));
    }
}
