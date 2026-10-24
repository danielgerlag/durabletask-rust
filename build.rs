fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/orchestrator_service.proto");
    tonic_prost_build::configure()
        .build_server(false)
        .compile_protos(&["proto/orchestrator_service.proto"], &["proto"])?;
    Ok(())
}
