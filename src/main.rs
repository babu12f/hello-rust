mod test;

use actix_web::http::header::CONTENT_TYPE;
use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
use hello_rust::Queue;
use std::io::{BufRead, BufReader};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const CONTROL_SOCKET: &str = "./queue.sock";

/// - nginx proxies requests to this process's HTTP server, which pushes each
///   one onto the queue.
/// - "forwarder" = a background thread looping on `queue.pop(...)` to send
///   requests on to the real downstream server.
#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let queue = Arc::new(Queue::open("./queue_data")?);
    println!("queue file: {}", queue.data_path().display());

    // Toggled by commands read from the control socket below; the forwarder
    // checks it before each pop. Pushing is never affected — requests keep
    // landing in the file either way.
    let paused = Arc::new(AtomicBool::new(true));

    // A stale socket file from a previous (ungracefully killed) run would
    // make bind() fail, so clear it out first.
    let _ = std::fs::remove_file(CONTROL_SOCKET);
    let listener = UnixListener::bind(CONTROL_SOCKET)?;
    println!(
        "control socket: {CONTROL_SOCKET} (e.g. echo pause | nc -U {CONTROL_SOCKET})"
    );

    let socket_paused = Arc::clone(&paused);
    let socket_queue = Arc::clone(&queue);
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let paused = Arc::clone(&socket_paused);
                    let queue = Arc::clone(&socket_queue);
                    thread::spawn(move || handle_control_connection(stream, paused, queue));
                }
                Err(e) => eprintln!("control socket accept error: {e}"),
            }
        }
    });

    let downstream_base =
        std::env::var("DOWNSTREAM_URL").unwrap_or_else(|_| "http://127.0.0.1:9000".to_string());
    println!("forwarding to downstream: {downstream_base}");

    let forwarder_queue = Arc::clone(&queue);
    let forwarder_paused = Arc::clone(&paused);
    thread::spawn(move || {
        let client = reqwest::blocking::Client::new();
        loop {
            if forwarder_paused.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(100));
                continue;
            }
            match forwarder_queue.pop() {
                Ok(Some(msg)) => match parse_record(&msg) {
                    Some(parsed) => match forward(&client, &downstream_base, &parsed) {
                        Ok(resp) => println!(
                            "forwarded {} {} -> {}",
                            parsed.method,
                            parsed.uri,
                            resp.status()
                        ),
                        Err(e) => eprintln!("forward error: {e}"),
                    },
                    None => eprintln!("forwarder: failed to parse stored record"),
                },
                Ok(None) => thread::sleep(Duration::from_millis(100)),
                Err(e) => {
                    eprintln!("pop error: {e}");
                    break;
                }
            }
        }
    });

    let http_queue = Arc::clone(&queue);
    println!("http server listening on 127.0.0.1:8080 (point nginx's upstream here)");
    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(Arc::clone(&http_queue)))
            .default_service(web::route().to(receive_request))
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}

async fn receive_request(
    queue: web::Data<Arc<Queue>>,
    req: HttpRequest,
    body: web::Bytes,
) -> HttpResponse {
    let mut record = format!("{} {}\n", req.method(), req.uri()).into_bytes();
    for (name, value) in req.headers() {
        record.extend_from_slice(name.as_str().as_bytes());
        record.extend_from_slice(b": ");
        record.extend_from_slice(value.as_bytes());
        record.push(b'\n');
    }
    record.push(b'\n'); // blank line separates headers from body, same as real HTTP
    record.extend_from_slice(&compact_json_body(&req, &body));

    match queue.push(&record) {
        Ok(()) => HttpResponse::Accepted().finish(),
        Err(e) => {
            eprintln!("push error: {e}");
            HttpResponse::InternalServerError().finish()
        }
    }
}

struct ParsedRequest {
    method: String,
    uri: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

/// Reverses the format `receive_request` wrote: a `METHOD URI\n` line,
/// `Name: value\n` header lines, a blank line, then the raw body bytes.
fn parse_record(record: &[u8]) -> Option<ParsedRequest> {
    let line_end = record.iter().position(|&b| b == b'\n')?;
    let request_line = std::str::from_utf8(&record[..line_end]).ok()?;
    let (method, uri) = request_line.split_once(' ')?;

    let mut pos = line_end + 1;
    let mut headers = Vec::new();
    loop {
        let rest = &record[pos..];
        let next_nl = rest.iter().position(|&b| b == b'\n')?;
        if next_nl == 0 {
            pos += 1; // blank line -> end of headers
            break;
        }
        let header_line = std::str::from_utf8(&rest[..next_nl]).ok()?;
        if let Some((name, value)) = header_line.split_once(": ") {
            headers.push((name.to_string(), value.to_string()));
        }
        pos += next_nl + 1;
    }

    Some(ParsedRequest {
        method: method.to_string(),
        uri: uri.to_string(),
        headers,
        body: record[pos..].to_vec(),
    })
}

/// Hop-by-hop / request-specific headers that must not be replayed as-is
/// against the downstream host.
const SKIPPED_HEADERS: &[&str] = &["host", "content-length"];

fn forward(
    client: &reqwest::blocking::Client,
    downstream_base: &str,
    parsed: &ParsedRequest,
) -> reqwest::Result<reqwest::blocking::Response> {
    let url = format!("{downstream_base}{}", parsed.uri);
    let method =
        reqwest::Method::from_bytes(parsed.method.as_bytes()).unwrap_or(reqwest::Method::GET);

    let mut builder = client.request(method, url);
    for (name, value) in &parsed.headers {
        if SKIPPED_HEADERS.contains(&name.to_ascii_lowercase().as_str()) {
            continue;
        }
        builder = builder.header(name, value);
    }
    builder.body(parsed.body.clone()).send()
}

/// If the body is JSON, re-serialize it compactly so any incidental
/// pretty-printing (indentation/newlines) from the caller doesn't take up
/// space in the queue file. Falls back to the raw bytes for anything else,
/// or if the body claims to be JSON but isn't valid.
fn compact_json_body(req: &HttpRequest, body: &[u8]) -> Vec<u8> {
    let is_json = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.contains("application/json"));

    if !is_json {
        return body.to_vec();
    }

    serde_json::from_slice::<serde_json::Value>(body)
        .and_then(|value| serde_json::to_vec(&value))
        .unwrap_or_else(|_| body.to_vec())
}

fn handle_control_connection(stream: UnixStream, paused: Arc<AtomicBool>, queue: Arc<Queue>) {
    for line in BufReader::new(stream).lines() {
        let Ok(line) = line else { break };
        match line.trim() {
            "pause" => {
                paused.store(true, Ordering::SeqCst);
                println!("control socket: pause -> popping paused");
            }
            "resume" => {
                paused.store(false, Ordering::SeqCst);
                println!("control socket: resume -> popping resumed");
            }
            "push_test_msg" => match queue.push(b"test message") {
                Ok(()) => println!("control socket: pushed test message"),
                Err(e) => eprintln!("control socket: push failed: {e}"),
            },
            "" => {}
            other => println!("control socket: unknown command {other:?}"),
        }
    }
}
