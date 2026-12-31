mod test;

use hello_rust::Queue;
use std::io::{BufRead, BufReader};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const CONTROL_SOCKET: &str = "./queue.sock";

/// Demo only: simulates the real usage pattern without any web framework.
/// - "nginx handler" = this main thread calling `queue.push(...)`
/// - "forwarder" = a background thread looping on `queue.pop(...)`
fn main() -> std::io::Result<()> {
    // test::test();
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
    let forwarder = thread::spawn(move || loop {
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

    for i in 0..5 {
        let msg = format!("request-{i}");
        println!("received <- {msg}");
        queue.push(msg.as_bytes())?;
        thread::sleep(Duration::from_millis(50));
    }

    // Block here instead of returning, so the process (and the forwarder
    // thread with it) keeps running until killed (Ctrl+C) — this stands in
    // for a real web server's blocking accept loop on the main thread.
    println!("push loop done; forwarder keeps running, Ctrl+C to stop");
    forwarder.join().unwrap();
    Ok(())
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
