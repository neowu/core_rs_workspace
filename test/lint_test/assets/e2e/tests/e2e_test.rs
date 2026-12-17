#[test]
fn calls() {
    e2e::helper();
    e2e::shown(&visibility::a::Shown);
    visibility::a::eleven();
}
