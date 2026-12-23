// open only by its own declaration: users outside take the re-export
pub(crate) mod inner;

pub(crate) use inner::Leaked;

mod child {
    // inside the module, the definition is named
    use super::Leaked;

    const _: Leaked = Leaked;
}
