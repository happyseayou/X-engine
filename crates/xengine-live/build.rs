fn main() {
    println!("cargo:rerun-if-changed=src/verbs.c");
    cc::Build::new().file("src/verbs.c").compile("raw_rx");
    println!("cargo:rustc-link-lib=ibverbs");
}
