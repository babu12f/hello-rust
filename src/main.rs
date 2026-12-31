mod test;

use actix_web::{web, App, HttpResponse, HttpServer};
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

    let forwarder_queue = Arc::clone(&queue);
    let forwarder_paused = Arc::clone(&paused);
    thread::spawn(move || loop {
        if forwarder_paused.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(100));
            continue;
        }
        match forwarder_queue.pop() {
            Ok(Some(msg)) => {
                println!("forwarding -> {}", String::from_utf8_lossy(&msg));
            }
            Ok(None) => thread::sleep(Duration::from_millis(100)),
            Err(e) => {
                eprintln!("pop error: {e}");
                break;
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

async fn receive_request(queue: web::Data<Arc<Queue>>, body: web::Bytes) -> HttpResponse {
    match queue.push(&body) {
        Ok(()) => HttpResponse::Accepted().finish(),
        Err(e) => {
            eprintln!("push error: {e}");
            HttpResponse::InternalServerError().finish()
        }
    }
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
