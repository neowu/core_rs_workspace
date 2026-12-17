pub(super) fn run() {
    let _shown = crate::a::four();
    crate::a::ten();
    // also called by a test of another crate, which justifies no `pub`
    crate::a::eleven();
    crate::a::seventeen();
    let _local = crate::parts::Local;
}
