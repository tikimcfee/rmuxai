use crate::agy::flock_held;

/// Asks for each lock with [`flock_held`]: there is no `/proc/<pid>/fdinfo` to
/// read without taking one.
pub(crate) fn new_lock_probe(_presence_dir: &str) -> Box<dyn Fn(&str) -> bool + Send + Sync> {
    Box::new(flock_held)
}
