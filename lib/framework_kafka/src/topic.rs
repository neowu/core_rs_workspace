use std::marker::PhantomData;

pub struct Topic<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Topic<T> {
    pub const fn new(name: &'static str) -> Topic<T> {
        Topic { name, _marker: PhantomData }
    }
}
