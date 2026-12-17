// modules only use each other, nothing reaches them from outside
#![allow(dead_code)]

mod marked;
mod nested;
mod pair;
mod tested;
mod triangle;
mod unneeded;

#[cfg(test)]
mod tests {
    #[test]
    fn uses_dependency() {
        visibility::entry();
    }
}
