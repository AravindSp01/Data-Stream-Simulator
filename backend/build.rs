// DuckDB is linked as a prebuilt shared library that libduckdb-sys downloads
// into `target/duckdb-download/<target>/<version>/`. Point the binary's runtime
// search path there (and next to the binary), so `cargo run` works without
// setting LD_LIBRARY_PATH. The Docker image copies the library to /usr/local/lib.
fn main() {
    let target = std::env::var("TARGET").unwrap_or_default();
    let version = "v2.0.1"; // keep in step with the duckdb crate version (1.20001.x = DuckDB 2.0.1)
    if target.contains("linux") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,$ORIGIN");
        println!("cargo:rustc-link-arg=-Wl,-rpath,$ORIGIN/../duckdb-download/{target}/{version}");
    } else if target.contains("apple") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,@executable_path");
        println!("cargo:rustc-link-arg=-Wl,-rpath,@executable_path/../duckdb-download/{target}/{version}");
    }
    println!("cargo:rerun-if-changed=build.rs");
}
