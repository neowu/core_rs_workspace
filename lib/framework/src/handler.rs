use crate::exception::Exception;

// Each state borrow has its own Send future, kept concrete inside the spawned task.
#[doc(hidden)]
pub trait Handler<'a, S, I>: Send + Sync + 'static {
    type Future: Future<Output = Result<(), Exception>> + Send + 'a;

    fn handle(&self, state: &'a S, input: I) -> Self::Future;
}

impl<'a, S: 'a, I, H, Fut> Handler<'a, S, I> for H
where
    H: Fn(&'a S, I) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), Exception>> + Send + 'a,
{
    type Future = Fut;

    fn handle(&self, state: &'a S, input: I) -> Self::Future {
        self(state, input)
    }
}
