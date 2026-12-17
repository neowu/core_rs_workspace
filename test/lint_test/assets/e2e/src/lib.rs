// used only by the tests of this crate, which stand for callers
pub fn helper() {}

// names a type of the crate under test, which a test crate does not hold `pub`
pub fn shown(_shown: &visibility::a::Shown) {}
