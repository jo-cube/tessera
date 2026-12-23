// Only the synthetic suite needs macOS process counters.
fn main() {
    println!("cargo:rustc-check-cfg=cfg(rocksdb)");
    println!("cargo:rerun-if-changed=native.cc");
    println!("cargo:rerun-if-env-changed=ROCKSDB_DIR");
    if std::env::var("CARGO_CFG_TARGET_OS").unwrap() != "macos" {
        return;
    }
    let mut native = cc::Build::new();
    native
        .cpp(true)
        .std("c++20")
        .file("native.cc")
        .define("NDEBUG", None);
    let Ok(root) = std::env::var("ROCKSDB_DIR") else {
        native.compile("bench_native");
        return;
    };
    native
        .include(format!("{root}/include"))
        .define("WITH_ROCKSDB", None)
        .compile("bench_native");
    println!("cargo:rustc-cfg=rocksdb");
    println!("cargo:rustc-link-search=native={root}");
    println!("cargo:rustc-link-lib=static=rocksdb");
    println!("cargo:rustc-link-search=native=/opt/homebrew/opt/lz4/lib");
    println!("cargo:rustc-link-search=native=/opt/homebrew/opt/zstd/lib");
    for lib in ["lz4", "zstd", "z", "bz2", "c++"] {
        println!("cargo:rustc-link-lib={lib}");
    }
}
