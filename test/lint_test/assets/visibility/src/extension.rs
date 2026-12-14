pub mod deep;

// handed on here, so `deep` is not the way in
pub use self::deep::handed;

// lint: expect(unused_pub), API for other workspaces, reached only through this module
pub fn hook() {}
