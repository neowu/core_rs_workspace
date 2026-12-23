use std::marker::PhantomData;

pub struct Subject<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub name: &'static str,
    _marker: PhantomData<T>,
}

impl<T> Subject<T> {
    // lint: expect(unused_pub) api for other workspaces
    pub const fn new(name: &'static str) -> Subject<T> {
        Subject { name, _marker: PhantomData }
    }
}
