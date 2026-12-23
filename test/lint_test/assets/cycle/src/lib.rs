// modules only use each other, nothing reaches them from outside
#![allow(dead_code)]

mod below;
mod marked;
mod nested;
mod other;
mod pair;
mod tested;
mod triangle;
mod unneeded;

// reported once, with its field and method
struct Shared {
    id: u8,
}

impl Shared {
    fn id(&self) -> u8 {
        self.id
    }
}

const LIMIT: u8 = 1;

// only a test below uses it
fn tested() {}

#[cfg(test)]
mod tests {
    #[test]
    fn uses_dependency() {
        visibility::entry();
    }
}
