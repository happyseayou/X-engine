fn main() {
    println!("cargo:rerun-if-changed=native/xdp_loader.c");
    cc::Build::new()
        .file("native/xdp_loader.c")
        .warnings(true)
        .compile("xengine_xdp_loader");
    println!("cargo:rustc-link-lib=bpf");
    println!("cargo:rustc-link-lib=elf");
    println!("cargo:rustc-link-lib=z");
}
