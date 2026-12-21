//! `fleet`: the FleetCI command line.

use clap::Parser;
use fleet_cli::{exit, Cli, Client, Settings};

fn main() {
    // clap prints usage errors itself and exits with 2, as design 19.1 wants.
    let cli = Cli::parse();
    let env = |k: &str| std::env::var(k).ok();
    let code = match Settings::resolve(cli.url.as_deref(), cli.config.as_deref(), &env) {
        Err(e) => fail(&e),
        Ok(settings) => {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    eprintln!("fleet: cannot start the runtime: {e}");
                    std::process::exit(exit::INFRA);
                }
            };
            rt.block_on(async {
                let client = match Client::new(settings) {
                    Ok(c) => c,
                    Err(e) => return fail(&e),
                };
                let mut out = std::io::stdout().lock();
                match fleet_cli::run(&cli, &client, &mut out).await {
                    Ok(code) => code,
                    Err(e) => fail(&e),
                }
            })
        }
    };
    std::process::exit(code);
}

fn fail(e: &fleet_cli::CliError) -> i32 {
    eprintln!("fleet: {} [{}]", e.message, e.code);
    e.exit
}
