use super::helper;

mod one;
mod two;

pub(crate) fn run() -> u32 {
    one::run() + two::run() + helper::held()
}
