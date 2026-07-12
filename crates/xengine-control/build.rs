fn main() {
    let protoc = protoc_bin_vendored::protoc_bin_path().expect("vendored protoc");
    std::env::set_var("PROTOC", protoc);
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &[
                "../../proto/xengine_control.proto",
                "../../proto/xengine_telemetry.proto",
            ],
            &["../../proto"],
        )
        .expect("compile control protobuf");
    println!("cargo:rerun-if-changed=../../proto/xengine_control.proto");
    println!("cargo:rerun-if-changed=../../proto/xengine_telemetry.proto");
}
