fn main() {
    println!("cargo:rerun-if-changed=native/xengine_mpi.c");
    let hdf5 = pkg_config::Config::new()
        .cargo_metadata(true)
        .probe("hdf5-openmpi")
        .expect("parallel HDF5 (pkg-config hdf5-openmpi) is required");
    let mpi = pkg_config::Config::new()
        .cargo_metadata(true)
        .probe("ompi-c")
        .expect("OpenMPI development files (pkg-config ompi-c) are required");
    let mut build = cc::Build::new();
    build.file("native/xengine_mpi.c").warnings(true).std("c11");
    for path in hdf5.include_paths.iter().chain(mpi.include_paths.iter()) {
        build.include(path);
    }
    build.compile("xengine_mpi_native");
}
