//! `tolmach`: the gateway with the bundled venues (LMAX, Binance).

fn main() -> anyhow::Result<()> {
    tolmach_server::cli::main(|_| {})
}
