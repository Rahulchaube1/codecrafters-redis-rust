use std::env;
use std::process;

use codecrafters_redis::config::Config;
use codecrafters_redis::server;

fn main() {
    let config = match Config::from_args(env::args()) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("argument error: {err}");
            process::exit(1);
        }
    };

    let (listener, local_addr, state) = match server::bind_server(config) {
        Ok(res) => res,
        Err(err) => {
            eprintln!("failed to bind server: {err}");
            process::exit(1);
        }
    };

    eprintln!("Redis server listening on {local_addr}");
    if let Err(err) = server::run_accept_loop(listener, state) {
        eprintln!("server error: {err}");
        process::exit(1);
    }
}
