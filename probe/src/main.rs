mod args;
mod services;
mod soak;
#[cfg(test)]
mod tests;

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;

use dxlink_rs::{ClientConfig, DXLinkClient, DXLinkWebSocketClient, FeedEvent};
use serde_json::{Map, Value};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};

use args::{Args, DEMO, HELP, Mode};

type Sender = mpsc::UnboundedSender<Result<Value, String>>;
type Receiver = mpsc::UnboundedReceiver<Result<Value, String>>;

// Same initial response budget as the live tests. The market can be quiet after a snapshot.
const FIRST_RESPONSE: Duration = Duration::from_secs(20);

fn feed_record(event: &FeedEvent) -> Value {
    let mut record: Map<_, _> = event
        .iter()
        .map(|(k, v)| (k.to_owned(), v.clone()))
        .collect();
    record.insert("eventType".into(), event.event_type().into());
    Value::Object(record)
}

fn human(record: &Value) -> String {
    let Some(kind) = record["eventType"].as_str() else {
        return record
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| format!("{key:<18} {value}"))
            .collect::<Vec<_>>()
            .join("\n");
    };
    let mut line = format!("{kind} {}", record["eventSymbol"]);
    for (key, value) in record.as_object().unwrap() {
        if !matches!(key.as_str(), "eventType" | "eventSymbol") && !value.is_null() {
            if kind == "DOM"
                && matches!(key.as_str(), "bids" | "asks")
                && let Some(orders) = value.as_array()
            {
                let levels = orders
                    .iter()
                    .map(|level| format!("{} x {}", level["price"], level["size"]))
                    .collect::<Vec<_>>()
                    .join(", ");
                line.push_str(&format!("  {key}=[{levels}]"));
            } else {
                line.push_str(&format!("  {key}={value}"));
            }
        }
    }
    line
}

struct Output {
    json: bool,
    token: String,
}

impl Output {
    // Server-controlled fields (including JSON keys) can echo credentials.
    fn safe(&self, line: &str) -> bool {
        if self.token.is_empty() {
            return true;
        }
        let quoted = Value::String(self.token.clone()).to_string();
        !line.contains(&self.token) && !line.contains(&quoted[1..quoted.len() - 1])
    }

    fn write(&self, record: &Value) -> Result<(), String> {
        let line = if self.json {
            record.to_string()
        } else {
            human(record)
        };
        if !self.safe(&line) {
            return Err("suppressed output containing credentials".into());
        }
        writeln!(io::stdout().lock(), "{line}").map_err(|_| "cannot write stdout".into())
    }
}

async fn print(
    client: &dyn DXLinkClient,
    args: &Args,
    tx: Sender,
    mut rx: Receiver,
    mut write: impl FnMut(&Value) -> Result<(), String>,
) -> Result<(), String> {
    let (_feeds, _book, _chart);
    match &args.mode {
        Mode::Feed(types) => {
            let sink = tx.clone();
            _feeds = services::feeds(client, args, types, &tx, move |batch| {
                for event in batch {
                    let _ = sink.send(Ok(feed_record(event)));
                }
            });
        }
        Mode::Book => _book = services::book(client, args, tx),
        Mode::Chart(script) => _chart = services::chart(client, args, script, tx),
        Mode::Soak(_) => unreachable!(),
    }
    client.connect(&args.url);
    let start = Instant::now();
    let end = args.duration.map(|d| start + d);
    let mut deadline = Some(start + args.duration.unwrap_or(FIRST_RESPONSE).min(FIRST_RESPONSE));
    let mut received = false;
    loop {
        let message = match deadline {
            Some(until) if Instant::now() >= until => break,
            Some(until) => match timeout_at(until, rx.recv()).await {
                Err(_) => break,
                Ok(message) => message,
            },
            None => rx.recv().await,
        };
        let record = message.ok_or("stream closed")??;
        write(&record)?;
        received = true;
        deadline = end;
    }
    if received {
        Ok(())
    } else {
        Err("no data before timeout".into())
    }
}

async fn run(args: Args, output: &Output) -> Result<(), String> {
    let client = DXLinkWebSocketClient::new(ClientConfig::default());
    let (tx, rx) = mpsc::unbounded_channel();
    let errors = tx.clone();
    client.add_error_listener(Box::new(move |err| {
        let _ = errors.send(Err(err.to_string()));
    }));
    if !output.token.is_empty() {
        client.set_auth_token(&output.token);
    }
    let result = if let Mode::Soak(duration) = args.mode {
        let report = soak::run(&client, &args, duration, tx, rx).await;
        output.write(&report)?;
        if report["ok"] == true {
            Ok(())
        } else {
            Err("soak failed".into())
        }
    } else {
        print(&client, &args, tx, rx, |event| output.write(event)).await
    };
    client.disconnect();
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if env::args().skip(1).any(|s| s == "--help" || s == "-h") {
        println!("{HELP}");
        return ExitCode::SUCCESS;
    }
    let args = match Args::parse(env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("probe: {error}");
            return ExitCode::FAILURE;
        }
    };
    let token = if args.url == DEMO {
        String::new()
    } else {
        env::var("DXLINK_API_TOKEN").unwrap_or_default()
    };
    let output = Output {
        json: args.json,
        token,
    };
    match run(args, &output).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if output.safe(&error) {
                eprintln!("probe: {error}");
            } else {
                eprintln!("probe: server error (credentials redacted)");
            }
            ExitCode::FAILURE
        }
    }
}
