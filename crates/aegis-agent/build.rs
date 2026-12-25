fn main() {
    println!("cargo:rerun-if-env-changed=BPFTIME_LIB_DIR");
    if std::env::var_os("CARGO_FEATURE_BPFTIME").is_some() {
        let dir = std::env::var("BPFTIME_LIB_DIR")
            .expect("set BPFTIME_LIB_DIR to the pinned bpftime_vm release directory");
        println!("cargo:rerun-if-changed={dir}/libbpftime_vm.a");
        println!("cargo:rustc-link-search=native={dir}");
        println!("cargo:rustc-link-lib=static=bpftime_vm");
        println!("cargo:rustc-link-lib=m");
    }
}
