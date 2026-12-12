use super::Answer;
use ::windows::{
    Win32::UI::Input::KeyboardAndMouse::{GetKeyState, VIRTUAL_KEY, VK_CONTROL, VK_MENU, VK_SHIFT},
    core::{BOOL, Interface, PWSTR},
};
use webview2_com::{
    AcceleratorKeyPressedEventHandler, FocusChangedEventHandler,
    Microsoft::Web::WebView2::Win32::{
        COREWEBVIEW2_PERMISSION_KIND_CLIPBOARD_READ, COREWEBVIEW2_PERMISSION_STATE_ALLOW,
        COREWEBVIEW2_PERMISSION_STATE_DENY, ICoreWebView2AcceleratorKeyPressedEventArgs2,
        ICoreWebView2PermissionRequestedEventArgs3,
    },
    PermissionRequestedEventHandler, take_pwstr,
};
use wry::WebViewExtWindows;

pub(super) fn install(
    view: &wry::WebView,
    ask: impl Fn(&str, Answer) + 'static,
) -> wry::Result<()> {
    let controller = view.controller();
    let focused = std::rc::Rc::new(std::cell::Cell::new(false));
    let mut token = 0;
    // SAFETY: the controller, events and deferred replies all stay on the
    // owning UI thread. The handlers do not retain the controller or WebView.
    unsafe {
        for active in [true, false] {
            let focus = focused.clone();
            let handler = FocusChangedEventHandler::create(Box::new(move |_, _| {
                focus.set(active);
                Ok(())
            }));
            if active {
                controller.add_GotFocus(&handler, &mut token)?;
            } else {
                controller.add_LostFocus(&handler, &mut token)?;
            }
        }

        controller.add_AcceleratorKeyPressed(
            &AcceleratorKeyPressedEventHandler::create(Box::new(|_, args| {
                let Some(args) = args else { return Ok(()) };
                let mut key = 0;
                args.VirtualKey(&mut key)?;
                let down = |vk: VIRTUAL_KEY| GetKeyState(i32::from(vk.0)) < 0;
                if super::app_shortcut(key, down(VK_CONTROL), down(VK_SHIFT), down(VK_MENU))
                    && let Ok(event) = args.cast::<ICoreWebView2AcceleratorKeyPressedEventArgs2>()
                {
                    // Handled=true would swallow the event before the App sees it.
                    event.SetIsBrowserAcceleratorKeyEnabled(false)?;
                }
                Ok(())
            })),
            &mut token,
        )?;

        view.webview().add_PermissionRequested(
            &PermissionRequestedEventHandler::create(Box::new(move |_, args| {
                let Some(args) = args else { return Ok(()) };
                let mut kind = Default::default();
                args.PermissionKind(&mut kind)?;
                if kind != COREWEBVIEW2_PERMISSION_KIND_CLIPBOARD_READ {
                    return Ok(());
                }
                // Default to denial even on failure or a runtime too old to
                // support single-use permission decisions.
                args.SetState(COREWEBVIEW2_PERMISSION_STATE_DENY)?;
                let Ok(single_use) = args.cast::<ICoreWebView2PermissionRequestedEventArgs3>()
                else {
                    return Ok(());
                };
                single_use.SetSavesInProfile(false)?;
                let mut initiated = BOOL::default();
                args.IsUserInitiated(&mut initiated)?;
                if !initiated.as_bool() || !focused.get() {
                    return Ok(());
                }
                let mut uri = PWSTR::null();
                args.Uri(&mut uri)?;
                let uri = take_pwstr(uri);
                let reply = args.GetDeferral()?;
                ask(
                    &uri,
                    Box::new(move |allow| {
                        if allow {
                            let _ = args.SetState(COREWEBVIEW2_PERMISSION_STATE_ALLOW);
                        }
                        let _ = reply.Complete();
                    }),
                );
                Ok(())
            })),
            &mut token,
        )?;
    }
    Ok(())
}
