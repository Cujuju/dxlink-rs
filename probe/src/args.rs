use std::time::Duration;

use dxlink_rs::feed::events::EventType;

pub const DEMO: &str = "wss://demo.dxfeed.com/market-data/dxlink-ws";
pub const HELP: &str = "\
probe [feed|book|chart|soak] [--symbol AAPL] [--url ws[s]://host/path] [--json]
  feed   --types Quote,Trade    Comma-separated event types. Repeat --symbol for more symbols.
  book   --source ntv           Five levels of bids and asks
  chart  --script EXPR          dxscript, defaults to plot(sma(close, 14))
  soak   --duration SECONDS     Check Quote, Trade and 5m Candle across two forced reconnects

Print until interrupted, or set --duration SECONDS. Use --json for one object per line.
Default server is the public demo (~15 min delay, ntv only, no chart service).
For another server, set DXLINK_API_TOKEN in the environment if required.";

#[derive(Debug, PartialEq)]
pub enum Mode {
    Feed(Vec<EventType>),
    Book,
    Chart(String),
    Soak(Duration),
}

pub struct Args {
    pub mode: Mode,
    pub symbols: Vec<String>,
    pub source: String,
    pub url: String,
    pub json: bool,
    pub duration: Option<Duration>,
}

impl Args {
    pub fn parse(args: impl Iterator<Item = String>) -> Result<Self, &'static str> {
        let mut args = args.peekable();
        let command = args.next_if(|s| !s.starts_with('-'));
        let mut symbols = Vec::new();
        let mut types = None;
        let mut script = None;
        let mut source = None;
        let mut url = DEMO.to_owned();
        let mut json = false;
        let mut duration = None;
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .filter(|s| !s.trim().is_empty() && !s.starts_with('-'))
                    .ok_or("missing option value")
            };
            match flag.as_str() {
                "--json" => json = true,
                "--url" => url = value()?,
                "--symbol" => symbols.push(value()?),
                "--source" => source = Some(value()?),
                "--types" => types = Some(value()?),
                "--script" => script = Some(value()?),
                "--duration" => {
                    let secs = value()?
                        .parse::<u32>()
                        .ok()
                        .filter(|&n| n > 0)
                        .ok_or("--duration needs a positive whole number of seconds")?;
                    duration = Some(Duration::from_secs(secs.into()));
                }
                _ => return Err("unknown option (see --help)"),
            }
        }
        let address = url
            .strip_prefix("wss://")
            .or_else(|| url.strip_prefix("ws://"));
        if address.is_none_or(|s| s.is_empty() || s.starts_with('/'))
            || url.contains(['@', '?', '#'])
        {
            return Err("use a ws:// or wss:// URL without credentials, query or fragment");
        }
        if symbols.is_empty() {
            symbols.push("AAPL".into());
        }
        let command = command.as_deref().unwrap_or("feed");
        if (command != "feed" && (types.is_some() || symbols.len() > 1))
            || (command != "chart" && script.is_some())
            || (!matches!(command, "feed" | "book") && source.is_some())
        {
            return Err("option does not apply to this command (see --help)");
        }
        let mode = match command {
            "feed" => Mode::Feed(
                types
                    .as_deref()
                    .unwrap_or("Quote,Trade")
                    .split(',')
                    .map(|s| s.trim().parse())
                    .collect::<Result<_, _>>()
                    .map_err(|_| "unknown event type (names are case sensitive)")?,
            ),
            "book" => Mode::Book,
            "chart" => Mode::Chart(script.unwrap_or_else(|| "plot(sma(close, 14))".into())),
            "soak" => Mode::Soak(duration.ok_or("soak requires --duration SECONDS")?),
            _ => return Err("unknown command (see --help)"),
        };
        Ok(Self {
            mode,
            symbols,
            source: source.unwrap_or_else(|| "ntv".into()),
            url,
            json,
            duration,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> Result<Args, &'static str> {
        Args::parse(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn defaults_and_overrides() {
        let args = parse("").unwrap();
        assert_eq!(args.url, DEMO);
        assert_eq!(args.symbols, ["AAPL"]);
        assert_eq!(
            args.mode,
            Mode::Feed(vec![EventType::Quote, EventType::Trade])
        );
        let args = parse("feed --types Candle --symbol A --symbol B --json").unwrap();
        assert_eq!(args.symbols, ["A", "B"]);
        assert_eq!(args.mode, Mode::Feed(vec![EventType::Candle]));
        assert!(args.json);
        let args = parse("soak --url ws://localhost --duration 120").unwrap();
        assert_eq!(args.mode, Mode::Soak(Duration::from_secs(120)));
        assert_eq!(args.url, "ws://localhost");
    }

    #[test]
    fn rejects_invalid_arguments_without_echoing_values() {
        for line in [
            "--token bad",
            "--token=bad",
            "--url ws://bad@host",
            "--url wss://host?token=bad",
            "--symbol",
            "--types bad",
            "soak",
            "soak --duration 0",
            "book --types Quote",
            "chart --duration bad",
        ] {
            assert!(!parse(line).err().unwrap().contains("bad"));
        }
    }
}
