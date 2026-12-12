use super::{Answer, Session, app_shortcut};
use std::{cell::RefCell, rc::Rc};
use url::Url;

const PAGE: &str = "https://design.example.test/project";

fn ready() -> Session {
    let session = Session::default();
    session.set_visible(true);
    session.gate.set_loaded(true);
    session
}

fn record(answers: &Rc<RefCell<Vec<bool>>>) -> Answer {
    let answers = answers.clone();
    Box::new(move |allow| answers.borrow_mut().push(allow))
}

#[test]
fn only_the_visible_loaded_app_can_prompt() {
    let session = Session::default();
    let origin = Url::parse(PAGE).unwrap().origin();
    let answers = Rc::default();
    let ask = |uri: &str| session.gate.request(&origin, uri, record(&answers));
    assert!(ask(PAGE).is_none());
    session.set_visible(true);
    assert!(ask(PAGE).is_none());
    session.gate.set_loaded(true);
    session.set_visible(false);
    assert!(ask(PAGE).is_none());
    session.set_visible(true);
    let rejected = [
        "",
        "http://design.example.test/",
        "https://design.example.test:9000/",
        "https://design.example.test.evil.test/",
        "https://name@design.example.test/",
        "blob:https://design.example.test/file",
        "https://design.example.test/_pioneer/view-bootstrap/token",
    ];
    for uri in rejected {
        assert!(ask(uri).is_none(), "{uri}");
    }
    assert_eq!(*answers.borrow(), vec![false; rejected.len() + 3]);
    assert!(ask(PAGE).is_some());
}

#[test]
fn consent_only_completes_one_request_and_never_queues_another() {
    let session = ready();
    let origin = Url::parse(PAGE).unwrap().origin();
    let answers = Rc::default();
    let ask = || session.gate.request(&origin, PAGE, record(&answers));
    let first = ask().unwrap();
    assert!(first.pending());
    assert!(ask().is_none());
    first.resolve(true);
    first.resolve(true);
    assert!(!first.pending());
    drop(first);
    drop(ask().unwrap()); // prompt closed without an answer
    assert_eq!(*answers.borrow(), [false, true, false]);
}

#[test]
fn late_consent_after_hide_navigation_or_close_is_ignored() {
    let session = ready();
    let origin = Url::parse(PAGE).unwrap().origin();
    let answers = Rc::default();
    let ask = || {
        session
            .gate
            .request(&origin, PAGE, record(&answers))
            .unwrap()
    };
    let hidden = ask();
    session.set_visible(false);
    session.set_visible(true);
    hidden.resolve(true);
    drop(hidden);
    let old_document = ask();
    session.gate.set_loaded(false);
    session.gate.set_loaded(true);
    old_document.resolve(true);
    drop(old_document);
    let closed = ask();
    drop(session);
    closed.resolve(true);
    assert_eq!(*answers.borrow(), [false, false, false]);
}

#[test]
fn only_conflicting_browser_shortcuts_are_released() {
    for key in [b'C', b'R'] {
        let key = u32::from(key);
        assert!(app_shortcut(key, true, true, false));
        assert!(!app_shortcut(key, false, true, false));
        assert!(!app_shortcut(key, true, false, false));
        assert!(!app_shortcut(key, true, true, true));
    }
    for key in [b'V', b'X', b'P', b'T'] {
        assert!(!app_shortcut(u32::from(key), true, true, false));
    }
}
