//! The generated Agent API files are what the contract gives: regenerated in memory from
//! specs/agent-api/openapi.json and compared with the committed files.

#[allow(dead_code)]
#[path = "../tools/agent-api-codegen/src/codegen.rs"]
mod codegen;

#[test]
fn the_generated_files_are_what_the_contract_gives() {
    let root = env!("CARGO_MANIFEST_DIR");
    let spec =
        std::fs::read_to_string(format!("{root}/{}", codegen::SPEC_PATH)).expect("the contract");
    let files = codegen::generate(&spec).expect("the contract generates");
    assert_eq!(files.len(), 4);
    for file in files {
        let current = std::fs::read_to_string(format!("{root}/{}", file.path))
            .unwrap_or_else(|error| panic!("{}: {error}", file.path));
        assert!(
            current == file.text,
            "{} is stale: run `cargo run -p beam-agent-api-codegen` in sdks/rust",
            file.path
        );
    }
}
