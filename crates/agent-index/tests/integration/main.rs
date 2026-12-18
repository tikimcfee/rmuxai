pub(crate) static PATH_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

mod partial_clone;
mod unreadable_source;
