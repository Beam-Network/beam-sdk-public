//! Generates the Agent API models, operation table and client methods of beam-network-sdk from
//! the contract, `specs/agent-api/openapi.json`.
//!
//! ```text
//! cargo run -p beam-agent-api-codegen              write the files
//! cargo run -p beam-agent-api-codegen -- --check   fail when the files are not what the contract gives
//! ```

#[allow(dead_code)]
mod codegen;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

fn main() -> ExitCode {
    let check = std::env::args()
        .skip(1)
        .any(|argument| argument == "--check");
    match run(check) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("beam-agent-api-codegen: {error}");
            ExitCode::FAILURE
        }
    }
}

/// The SDK's directory, `sdks/rust`: two levels above this tool's manifest.
fn sdk_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn run(check: bool) -> Result<bool, String> {
    let root = sdk_root();
    let spec_path = root.join(codegen::SPEC_PATH);
    let spec = std::fs::read_to_string(&spec_path)
        .map_err(|error| format!("cannot read {}: {error}", spec_path.display()))?;
    let mut fresh = true;
    for file in codegen::generate(&spec)? {
        let target = root.join(file.path);
        let current = std::fs::read_to_string(&target).ok();
        if current.as_deref() == Some(file.text.as_str()) {
            continue;
        }
        if check {
            println!(
                "{} is stale: run cargo run -p beam-agent-api-codegen",
                file.path
            );
            fresh = false;
        } else {
            if let Some(directory) = target.parent() {
                std::fs::create_dir_all(directory)
                    .map_err(|error| format!("cannot create {}: {error}", directory.display()))?;
            }
            std::fs::write(&target, &file.text)
                .map_err(|error| format!("cannot write {}: {error}", target.display()))?;
            println!("wrote {}", file.path);
        }
    }
    Ok(fresh)
}
