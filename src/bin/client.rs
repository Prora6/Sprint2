use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use streaming_quotes::{
    load_tickers_from_path, StockQuote, PING_INTERVAL_MS, PING_PAYLOAD, UDP_RECV_BUF_SIZE,
};

fn usage() -> ! {
    eprintln!(
        "usage: client <tcp_addr> <udp_port> <tickers_file>\n\
         example: cargo run --bin client -- 127.0.0.1:7878 9000 tickers.txt"
    );
    std::process::exit(2);
}

fn main() {
    let mut args = std::env::args().skip(1);
    let tcp_addr = args.next().unwrap_or_else(|| usage());
    let udp_port = args.next().unwrap_or_else(|| usage());
    let tickers_path = args.next().unwrap_or_else(|| usage());

    let tickers = match load_tickers_from_path(&tickers_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };

    let mut tickers_sorted: Vec<String> = tickers.into_iter().collect();
    tickers_sorted.sort();
    let tickers_csv = tickers_sorted.join(",");

    let udp_bind: SocketAddr = match format!("127.0.0.1:{udp_port}").parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("invalid udp port {udp_port}: {e}");
            std::process::exit(1);
        }
    };

    let udp = match UdpSocket::bind(udp_bind) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed to bind UDP {udp_bind}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("UDP listening on {udp_bind}");

    let tcp = match TcpStream::connect(&tcp_addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("failed to connect TCP {tcp_addr}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("TCP connected to {tcp_addr}");

    let mut tcp_write = match tcp.try_clone() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("tcp clone failed: {e}");
            std::process::exit(1);
        }
    };
    let mut tcp_read = BufReader::new(tcp);

    let cmd = format!("STREAM {udp_bind} {tickers_csv}\n");
    if let Err(e) = tcp_write.write_all(cmd.as_bytes()) {
        eprintln!("failed to send STREAM: {e}");
        std::process::exit(1);
    }
    if let Err(e) = tcp_write.flush() {
        eprintln!("failed to flush STREAM: {e}");
        std::process::exit(1);
    }

    let mut response = String::new();
    if let Err(e) = tcp_read.read_line(&mut response) {
        eprintln!("failed to read response: {e}");
        std::process::exit(1);
    }
    let response = response.trim_end();
    if response != "OK" {
        eprintln!("server rejected subscription: {response}");
        std::process::exit(1);
    }
    eprintln!("subscribed: {tickers_csv}");

    let running = Arc::new(AtomicBool::new(true));
    let server_udp: Arc<Mutex<Option<SocketAddr>>> = Arc::new(Mutex::new(None));

    {
        let running = Arc::clone(&running);
        let server_udp = Arc::clone(&server_udp);
        let ping_sock = match udp.try_clone() {
            Ok(s) => s,
            Err(e) => {
                eprintln!("udp clone failed: {e}");
                std::process::exit(1);
            }
        };
        thread::spawn(move || {
            let interval = Duration::from_millis(PING_INTERVAL_MS);
            while running.load(Ordering::SeqCst) {
                let addr = server_udp.lock().ok().and_then(|g| *g);
                if let Some(addr) = addr {
                    let _ = ping_sock.send_to(format!("{PING_PAYLOAD}\n").as_bytes(), addr);
                }
                thread::sleep(interval);
            }
        });
    }

    {
        let running = Arc::clone(&running);
        thread::spawn(move || {
            let mut buf = String::new();
            loop {
                buf.clear();
                match tcp_read.read_line(&mut buf) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            running.store(false, Ordering::SeqCst);
        });
    }

    let mut buf = [0u8; UDP_RECV_BUF_SIZE];
    while running.load(Ordering::SeqCst) {
        if let Err(e) = udp.set_read_timeout(Some(Duration::from_millis(500))) {
            eprintln!("set_read_timeout: {e}");
            break;
        }

        match udp.recv_from(&mut buf) {
            Ok((n, from)) => {
                if let Ok(mut guard) = server_udp.lock() {
                    *guard = Some(from);
                }
                let text = String::from_utf8_lossy(&buf[..n]);
                match StockQuote::from_wire_line(text.trim_end()) {
                    Ok(q) => {
                        println!(
                            "{}  price={:.4}  volume={}  ts={}",
                            q.ticker, q.price, q.volume, q.timestamp_ms
                        );
                    }
                    Err(e) => eprintln!("bad quote from {from}: {e} ({text:?})"),
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(e) => {
                eprintln!("UDP recv error: {e}");
                break;
            }
        }
    }

    running.store(false, Ordering::SeqCst);
    eprintln!("client stopped");
}
