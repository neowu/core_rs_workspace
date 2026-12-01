// lint: expect(unused_pub), API for other workspaces, reached only through this module
pub fn hook() {}

// handed on here, so `deep` is not the way in
pub use self::deep::handed;

pub mod deep;
