use crate::LIMIT;
use crate::Shared;

mod deep {
    fn item() -> u8 {
        crate::LIMIT
    }
}

fn item(shared: &Shared) -> u8 {
    shared.id() + shared.id + LIMIT
}

#[cfg(test)]
mod tests {
    #[test]
    fn uses_root() {
        crate::tested();
    }
}
