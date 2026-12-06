use crate::check::CheckMode;
use crate::controller::{CheckFinished, CheckRequest, DesktopUpdateController};
use crate::{DesktopUpdatePlan, DesktopUpdatePort, DesktopUpdateSnapshot};
use gpui_kit::{AnyWindowHandle, App, AppContext, Context, Task, Window};
use std::{path::PathBuf, sync::Arc, time::Duration};

const CHECK_INTERVAL: Duration = Duration::from_secs(2 * 60 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManualUpdateResult {
    UpToDate,
    Failed,
}

type Feedback<T> = (AnyWindowHandle, fn(T, &mut Window, &mut App));

pub struct DesktopUpdateRuntime {
    controller: DesktopUpdateController,
    port: Arc<dyn DesktopUpdatePort>,
    periodic: Option<Task<()>>,
    operation: Option<Task<()>>,
    manual_feedback: Option<Feedback<ManualUpdateResult>>,
    manual_banner_window: Option<AnyWindowHandle>,
    apply_error: Option<Feedback<String>>,
}

impl DesktopUpdateRuntime {
    pub fn new(runtime_home: PathBuf, port: Arc<dyn DesktopUpdatePort>) -> Self {
        Self {
            controller: DesktopUpdateController::new(runtime_home),
            port,
            periodic: None,
            operation: None,
            manual_feedback: None,
            manual_banner_window: None,
            apply_error: None,
        }
    }

    pub fn start(&mut self, cx: &mut Context<Self>) {
        if self.periodic.is_some() {
            return;
        }
        let executor = cx.background_executor().clone();
        let first_tick = executor.timer(CHECK_INTERVAL);
        self.check(None, cx);
        self.periodic = Some(cx.spawn(async move |runtime, cx| {
            first_tick.await;
            while runtime
                .update(cx, |runtime, cx| runtime.check(None, cx))
                .is_ok()
            {
                // Start a fresh delay on wake, so sleep does not replay missed checks.
                executor.timer(CHECK_INTERVAL).await;
            }
        }));
    }

    pub fn check_from_menu(
        &mut self,
        window: AnyWindowHandle,
        show_result: fn(ManualUpdateResult, &mut Window, &mut App),
        cx: &mut Context<Self>,
    ) {
        self.check(Some((window, show_result)), cx);
    }

    fn check(&mut self, manual: Option<Feedback<ManualUpdateResult>>, cx: &mut Context<Self>) {
        let mode = if manual.is_some() {
            CheckMode::Manual
        } else {
            CheckMode::Automatic
        };
        match self.controller.check(mode) {
            CheckRequest::Start(plan) => {
                self.manual_feedback = manual;
                self.manual_banner_window = manual.map(|(window, _)| window);
                self.execute(plan, cx);
                cx.notify();
            }
            CheckRequest::InProgress => {
                if let Some((window, _)) = manual {
                    // Keep the first live result target; only another explicit
                    // click can replace a window that was closed meanwhile.
                    let target_lost = !self.manual_feedback.is_some_and(|(current, _)| {
                        current == window || cx.windows().contains(&current)
                    });
                    if target_lost {
                        self.manual_feedback = manual;
                    }
                    if target_lost
                        || matches!(
                            self.snapshot().as_ref(),
                            DesktopUpdateSnapshot::Downloading { .. }
                        )
                    {
                        self.reveal_manual_banner(window, cx);
                    }
                }
            }
            CheckRequest::Unavailable => present(manual, ManualUpdateResult::Failed, cx),
            CheckRequest::Skip => {
                if let Some((window, _)) = manual
                    && self.snapshot().should_render_sidebar_panel()
                {
                    self.reveal_manual_banner(window, cx);
                }
            }
        }
    }

    fn reveal_manual_banner(&mut self, window: AnyWindowHandle, cx: &mut Context<Self>) {
        if self.manual_banner_window != Some(window) {
            self.manual_banner_window = Some(window);
            cx.notify();
        }
    }

    pub(crate) fn manual_banner_requested_in(&self, window: AnyWindowHandle) -> bool {
        self.manual_banner_window == Some(window)
    }

    pub(crate) fn snapshot(&self) -> Arc<DesktopUpdateSnapshot> {
        self.controller.snapshot()
    }

    pub(crate) fn apply(&mut self, feedback: Feedback<String>, cx: &mut Context<Self>) {
        if let Some(plan) = self.controller.apply() {
            self.apply_error = Some(feedback);
            self.execute(plan, cx);
        }
    }

    fn execute(&mut self, plan: DesktopUpdatePlan, cx: &mut Context<Self>) {
        let port = self.port.clone();
        self.operation = Some(cx.spawn(async move |runtime, cx| {
            let completion = cx.background_spawn(async move { port.execute(plan) }).await;
            let _ = runtime.update(cx, |runtime, cx| {
                let transition = runtime.controller.complete(completion);
                if transition.changed {
                    cx.notify();
                }
                if let Some(outcome) = transition.check_finished {
                    let feedback = runtime.manual_feedback.take();
                    match outcome {
                        CheckFinished::UpToDate => {
                            present(feedback, ManualUpdateResult::UpToDate, cx)
                        }
                        CheckFinished::Failed => present(feedback, ManualUpdateResult::Failed, cx),
                        CheckFinished::Ready => {}
                        CheckFinished::Cooldown => {
                            // This automatic check never reached the network. Retry
                            // once for the joined manual request, if it exists.
                            if let Some(feedback) =
                                feedback.filter(|(window, _)| cx.windows().contains(window))
                            {
                                runtime.check(Some(feedback), cx);
                            }
                        }
                    }
                }
                if transition.relaunch {
                    cx.quit();
                } else if let Some(next) = transition.next {
                    runtime.execute(next, cx);
                } else if transition.changed
                    && let Some(error) = runtime.controller.error()
                {
                    present(runtime.apply_error.take(), error.to_owned(), cx);
                }
            });
        }));
    }

    pub fn shutdown(&mut self) {
        self.periodic.take();
        self.manual_feedback.take();
        self.manual_banner_window.take();
        self.apply_error.take();
        self.controller.cancel();
        self.operation.take();
    }
}

fn present<T: 'static>(feedback: Option<Feedback<T>>, result: T, cx: &mut App) {
    if let Some((window, show)) = feedback {
        // A hidden/closed window is not required for the update to finish. If the
        // initiating window no longer exists, do not send a dialog to another one.
        cx.defer(move |cx| {
            let _ = window.update(cx, |_, window, cx| show(result, window, cx));
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DesktopUpdateCompletion;
    use gpui_kit::{Entity, Global, IntoElement, Render, TestAppContext, WindowHandle, div};
    use std::{collections::VecDeque, sync::Mutex};

    enum Outcome {
        NoUpdate,
        Available,
        Ready,
        Unreachable,
        Cooldown,
    }

    struct Script(Mutex<VecDeque<Outcome>>);

    impl DesktopUpdatePort for Script {
        fn execute(&self, plan: DesktopUpdatePlan) -> DesktopUpdateCompletion {
            let operation = plan.operation();
            match self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected operation")
            {
                Outcome::NoUpdate => DesktopUpdateCompletion::no_update(operation),
                Outcome::Available => {
                    DesktopUpdateCompletion::synthetic_update_available(operation)
                }
                Outcome::Ready => DesktopUpdateCompletion::synthetic_update_ready(operation),
                Outcome::Unreachable => {
                    DesktopUpdateCompletion::failed(operation, "offline".into())
                }
                Outcome::Cooldown => DesktopUpdateCompletion::synthetic_cooldown(plan),
            }
        }
    }

    struct Surface;
    impl Render for Surface {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div()
        }
    }

    fn open_window(cx: &TestAppContext) -> WindowHandle<Surface> {
        cx.update(|cx| {
            cx.open_window(Default::default(), |_, cx| cx.new(|_| Surface))
                .unwrap()
        })
    }

    #[derive(Default)]
    struct Alerts(Vec<ManualUpdateResult>);
    impl Global for Alerts {}

    fn record_alert(result: ManualUpdateResult, _: &mut Window, cx: &mut App) {
        cx.global_mut::<Alerts>().0.push(result);
    }

    fn setup(
        cx: &mut TestAppContext,
        outcomes: impl Into<VecDeque<Outcome>>,
    ) -> (Entity<DesktopUpdateRuntime>, Arc<Script>) {
        let port = Arc::new(Script(Mutex::new(outcomes.into())));
        let runtime = cx.update(|cx| {
            cx.set_global(Alerts::default());
            cx.new(|_| DesktopUpdateRuntime::new(std::env::temp_dir(), port.clone()))
        });
        (runtime, port)
    }

    #[gpui_kit::test]
    fn periodic_check_discovers_one_update_and_does_not_disturb_ready(cx: &mut TestAppContext) {
        let (runtime, port) = setup(cx, [Outcome::NoUpdate, Outcome::Available, Outcome::Ready]);
        cx.update(|cx| {
            runtime.update(cx, DesktopUpdateRuntime::start);
            runtime.update(cx, DesktopUpdateRuntime::start);
        });
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 2);
        assert!(matches!(
            cx.read(|cx| runtime.read(cx).snapshot()).as_ref(),
            DesktopUpdateSnapshot::Idle
        ));

        cx.executor()
            .advance_clock(CHECK_INTERVAL - Duration::from_secs(1));
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 2);
        cx.executor().advance_clock(Duration::from_secs(1));
        cx.run_until_parked();
        assert!(port.0.lock().unwrap().is_empty());
        let ready = cx.read(|cx| runtime.read(cx).snapshot());
        assert!(matches!(
            ready.as_ref(),
            DesktopUpdateSnapshot::Ready { .. }
        ));

        cx.executor().advance_clock(CHECK_INTERVAL);
        cx.run_until_parked();
        assert!(Arc::ptr_eq(
            &ready,
            &cx.read(|cx| runtime.read(cx).snapshot())
        ));
        assert!(cx.read(|cx| cx.global::<Alerts>().0.is_empty()));
    }

    #[gpui_kit::test]
    fn menu_joins_once_and_distinguishes_no_update_from_failure(cx: &mut TestAppContext) {
        let window = open_window(cx).into();
        let (runtime, port) = setup(
            cx,
            [
                Outcome::NoUpdate,
                Outcome::Unreachable,
                Outcome::Unreachable,
            ],
        );
        cx.update(|cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.start(cx);
                runtime.check_from_menu(window, record_alert, cx);
                runtime.check_from_menu(window, record_alert, cx);
            })
        });
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 2);
        assert_eq!(
            cx.read(|cx| cx.global::<Alerts>().0.clone()),
            [ManualUpdateResult::UpToDate]
        );

        cx.update(|cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.check_from_menu(window, record_alert, cx)
            })
        });
        cx.run_until_parked();
        cx.executor().advance_clock(CHECK_INTERVAL);
        cx.run_until_parked();
        assert!(port.0.lock().unwrap().is_empty());
        assert_eq!(
            cx.read(|cx| cx.global::<Alerts>().0.clone()),
            [ManualUpdateResult::UpToDate, ManualUpdateResult::Failed]
        );
    }

    #[gpui_kit::test]
    fn menu_joining_cooldown_retries_once_without_a_cached_error_alert(cx: &mut TestAppContext) {
        let window = open_window(cx).into();
        let (runtime, port) = setup(cx, [Outcome::Cooldown, Outcome::NoUpdate]);
        cx.update(|cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.start(cx);
                runtime.check_from_menu(window, record_alert, cx);
                runtime.check_from_menu(window, record_alert, cx);
            });
        });
        cx.run_until_parked();
        assert!(port.0.lock().unwrap().is_empty());
        assert_eq!(
            cx.read(|cx| cx.global::<Alerts>().0.clone()),
            [ManualUpdateResult::UpToDate]
        );
    }

    #[gpui_kit::test]
    fn a_new_menu_click_replaces_only_a_closed_result_target(cx: &mut TestAppContext) {
        #[derive(Default)]
        struct Recipients(Vec<(AnyWindowHandle, ManualUpdateResult)>);
        impl Global for Recipients {}

        fn record(result: ManualUpdateResult, window: &mut Window, cx: &mut App) {
            cx.global_mut::<Recipients>()
                .0
                .push((window.window_handle(), result));
        }

        let a = open_window(cx);
        let b = open_window(cx);
        let (runtime, port) = setup(cx, [Outcome::NoUpdate, Outcome::Unreachable]);
        cx.update(|cx| {
            cx.set_global(Recipients::default());
            runtime.update(cx, |runtime, cx| {
                runtime.check_from_menu(a.into(), record, cx);
                runtime.check_from_menu(b.into(), record, cx);
            });
        });
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 1);

        cx.update(|cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.check_from_menu(a.into(), record, cx)
            });
        });
        cx.update(|cx| {
            a.update(cx, |_, window, _| window.remove_window()).unwrap();
        });
        cx.update(|cx| {
            // Match the real menu path, including the window update around dispatch.
            b.update(cx, |_, _, cx| {
                runtime.update(cx, |runtime, cx| {
                    runtime.check_from_menu(b.into(), record, cx);
                    runtime.check_from_menu(b.into(), record, cx);
                });
            })
            .unwrap();
        });
        cx.run_until_parked();
        assert!(port.0.lock().unwrap().is_empty());
        assert_eq!(
            cx.read(|cx| cx.global::<Recipients>().0.clone()),
            [
                (a.into(), ManualUpdateResult::UpToDate),
                (b.into(), ManualUpdateResult::Failed),
            ]
        );
    }

    #[gpui_kit::test]
    fn manual_fallback_reveals_the_cached_banner_only_in_the_requesting_window(
        cx: &mut TestAppContext,
    ) {
        let (runtime, port) = setup(cx, [Outcome::Available, Outcome::Ready]);
        cx.update(gpui_kit::init);
        let other = open_window(cx);
        let (_, visual) = cx.add_window_view(|_, cx| {
            let config = crate::DesktopUpdateConfig::new(
                "Ready".into(),
                "Downloading".into(),
                "test-icon".into(),
                |_, _, _| {},
            );
            crate::DesktopUpdateView::new(runtime.clone(), config, cx).manual_fallback()
        });
        let handle = visual.update(|window, _| window.window_handle());
        visual.update(|_, cx| runtime.update(cx, DesktopUpdateRuntime::start));
        visual.run_until_parked();
        assert!(port.0.lock().unwrap().is_empty());
        assert!(
            visual
                .debug_bounds("desktop-update-sidebar-ready")
                .is_none()
        );

        visual.update(|_, cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.check_from_menu(other.into(), record_alert, cx);
            });
        });
        visual.run_until_parked();
        assert!(
            visual
                .debug_bounds("desktop-update-sidebar-ready")
                .is_none()
        );

        visual.update(|_, cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.check_from_menu(handle, record_alert, cx)
            });
        });
        visual.run_until_parked();
        assert!(
            visual
                .debug_bounds("desktop-update-sidebar-ready")
                .is_some()
        );
        assert!(visual.update(|_, cx| cx.global::<Alerts>().0.is_empty()));
    }

    #[gpui_kit::test]
    fn closing_prompt_target_does_not_stop_updater_but_shutdown_does(cx: &mut TestAppContext) {
        let main = open_window(cx);
        let floating = open_window(cx);
        let (runtime, port) = setup(
            cx,
            [Outcome::NoUpdate, Outcome::NoUpdate, Outcome::NoUpdate],
        );
        cx.update(|cx| {
            runtime.update(cx, |runtime, cx| {
                runtime.start(cx);
                runtime.check_from_menu(floating.into(), record_alert, cx);
            });
            floating
                .update(cx, |_, window, _| window.remove_window())
                .unwrap();
        });
        cx.run_until_parked();
        assert!(cx.read(|cx| cx.global::<Alerts>().0.is_empty()));
        cx.executor().advance_clock(CHECK_INTERVAL);
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 1);

        cx.update(|cx| {
            assert!(main.update(cx, |_, _, _| ()).is_ok());
            runtime.update(cx, |runtime, _| runtime.shutdown());
        });
        cx.executor().advance_clock(CHECK_INTERVAL);
        cx.run_until_parked();
        assert_eq!(port.0.lock().unwrap().len(), 1);
    }
}
