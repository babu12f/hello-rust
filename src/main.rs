mod test;

use hello_rust::Queue;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

/// Demo only: simulates the real usage pattern without any web framework.
/// - "nginx handler" = this main thread calling `queue.push(...)`
/// - "forwarder" = a background thread looping on `queue.pop(...)`
fn main() -> std::io::Result<()> {
    // test::test();
    let queue = Arc::new(Queue::open("./queue_data")?);
    println!("queue file: {}", queue.data_path().display());
    
    let forwarder_queue = Arc::clone(&queue);
    let forwarder = thread::spawn(move || loop {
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
