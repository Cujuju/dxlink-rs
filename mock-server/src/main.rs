use std::env;
use std::net::Ipv4Addr;

use mock_server::{Auth, Behaviour, Options};
use tokio::net::TcpListener;

const DEFAULT_PORT: u16 = 8080;
const USAGE: &str = "cargo run -p mock-server -- [--port PORT] [--auth public|accept|reject] [--mode normal|drop|slow|late|malformed]";

fn parse(mut args: impl Iterator<Item = String>) -> Result<(u16, Options), &'static str> {
    let mut port = DEFAULT_PORT;
    let mut options = Options::default();
    while let Some(arg) = args.next() {
        let value = args.next().ok_or(USAGE)?;
        match arg.as_str() {
            "--port" => port = value.parse().map_err(|_| USAGE)?,
            "--auth" => {
                options.auth = match value.as_str() {
                    "public" => Auth::Public,
                    "accept" => Auth::Accept,
                    "reject" => Auth::Reject,
                    _ => return Err(USAGE),
                }
            }
            "--mode" => {
                options.behaviour = match value.as_str() {
                    "normal" => Behaviour::Normal,
                    "drop" => Behaviour::DropFirstSession,
                    "slow" => Behaviour::Slow,
                    "late" => Behaviour::Late,
                    "malformed" => Behaviour::Malformed,
                    _ => return Err(USAGE),
                }
            }
            _ => return Err(USAGE),
        }
    }
    Ok((port, options))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::args().nth(1).as_deref() == Some("--help") {
        println!("{USAGE}");
        return Ok(());
    }
    let (port, options) = parse(env::args().skip(1))?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    println!("ws://{}", listener.local_addr()?);
    mock_server::run(listener, options, |_| {}).await?;
    Ok(())
}

#[test]
fn cli_options() {
    let args = |s: &str| parse(s.split_whitespace().map(String::from));
    assert_eq!(args("").unwrap(), (DEFAULT_PORT, Options::default()));
    let (port, options) = args("--port 0 --auth reject --mode drop").unwrap();
    assert_eq!(port, 0);
    assert_eq!(options.auth, Auth::Reject);
    assert_eq!(options.behaviour, Behaviour::DropFirstSession);
    for invalid in ["--port -1", "--auth", "--mode typo", "--unknown arg"] {
        assert!(args(invalid).is_err());
    }
}
