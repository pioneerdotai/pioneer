use once_cell::sync::OnceCell;
use ort::environment::Environment;

pub(crate) fn environment() -> ort::Result<&'static Environment> {
    static ENVIRONMENT: OnceCell<Environment> = OnceCell::new();
    ENVIRONMENT.get_or_try_init(|| ort::init().build())
}
