fn main() {
    println!("cargo:rerun-if-env-changed=XENGINE_CUDA_ARCHITECTURES");
    println!("cargo:rerun-if-changed=../../cuda/CMakeLists.txt");
    println!("cargo:rerun-if-changed=../../cuda/include/xengine_cuda.h");
    println!("cargo:rerun-if-changed=../../cuda/src/xengine_cuda.cu");
    if std::env::var_os("CARGO_FEATURE_CUDA").is_some() {
        let dst = cmake::Config::new("../../cuda")
            .define("CMAKE_BUILD_TYPE", "Release")
            .define(
                "CMAKE_CUDA_ARCHITECTURES",
                std::env::var("XENGINE_CUDA_ARCHITECTURES").unwrap_or_else(|_| "native".into()),
            )
            .build();
        println!("cargo:rustc-link-search=native={}/lib", dst.display());
        println!("cargo:rustc-link-lib=static=xengine_cuda");
        println!("cargo:rustc-link-lib=dylib=stdc++");
        println!("cargo:rustc-link-lib=dylib=cudart");
        println!("cargo:rustc-link-search=native=/usr/local/cuda/lib64");
        println!("cargo:rustc-link-search=native=/usr/local/cuda/targets/aarch64-linux/lib");
    }
}
