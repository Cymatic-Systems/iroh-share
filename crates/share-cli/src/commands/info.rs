use std::path::Path;

pub fn run(data_dir: &Path) {
    println!("iroh-share {}", env!("CARGO_PKG_VERSION"));
    println!("data dir:   {}", data_dir.display());
    println!(
        "blobs ALPN: {}",
        String::from_utf8_lossy(iroh_share_node::BLOBS_ALPN)
    );
}
