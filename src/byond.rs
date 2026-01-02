#[test]
fn gen_bindings() {
    byondapi::generate_bindings(env!("CARGO_CRATE_NAME"));
}
