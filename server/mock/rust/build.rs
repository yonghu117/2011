use std::{env, fs, path::PathBuf};

fn main() {
    let root = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let source = ["../../contracts/resource-limits.json", "../../../contracts/resource-limits.json"]
        .iter().map(|path| root.join(path)).find(|path| path.is_file())
        .expect("Room resource limits contract is missing; reinstall the Mock");
    println!("cargo:rerun-if-changed={}", source.display());
    fs::copy(source, PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("resource-limits.json"))
        .expect("Unable to stage Room resource limits contract");
}
