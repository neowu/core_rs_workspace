// used only inside this module
pub fn one() {}

// lint: expect(unused_pub), API for other workspaces
#[inline]
pub fn two() {}

pub(super) fn three() {}

// used by the sibling `b`, `Shown` only through its signature
pub fn four() -> Shown {
    Shown
}

pub struct Shown;

// used by the app
pub fn five() {
    one();
    three();
}

pub fn six() {}

// used only by the unit tests, which are no caller
pub fn seven() {}

// lint: expect(unused_pub), but the app uses it
pub fn eight() {}

// used by the app, and re-exported by `reexport`
pub fn nine() {}

// lint: expect(unused_pub), API for other workspaces that the crate uses too
pub fn ten() {}

// used by the sibling `b`, and by the tests of `e2e`, which justify no `pub`
pub fn eleven() {}

// called by no one, so it stays `pub` until it is removed, and `Held` in its signature with it
pub fn twelve(_held: &Held) {}

pub struct Held;

// used by the app, which never names `Aliased` or `Listed`: the aliases in the signature stand for them
pub fn thirteen() -> Alias {
    fifteen();
    sixteen();
    seventeen();
    Aliased
}

pub fn fourteen() -> List {
    Vec::new()
}

type Alias = Aliased;

type List = Vec<Listed>;

pub struct Aliased;

pub struct Listed;

// used in this module and by the unit tests of the crate, which hold `pub(super)`
pub(super) fn fifteen() {}

// the same, but a unit test needs no `pub`
pub fn sixteen() {}

// lint: expect(unused_pub), but only `pub` can be API
pub(crate) fn seventeen() {}

// lint: expect(unused_pub), API with its fields
pub struct Open {
    // lint: expect(unused_pub), but the marker on the struct covers it
    pub first: u32,
    pub second: u32,
}
