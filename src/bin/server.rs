use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rand::RngExt;

use streaming_quotes::{
    load_tickers_from_str, parse_stream_command, ticker_matches, StockQuote, StreamResponse,
    DEFAULT_TCP_ADDR, PING_PAYLOAD, PING_TIMEOUT_MS, QUOTE_INTERVAL_MS, UDP_RECV_BUF_SIZE,
};

const SERVER_TICKERS: &str = include_str!("../../assets/tickers.txt");

struct Subscription {
    last_ping: Instant,
    active: Arc<AtomicBool>,
    tx: Sender<StockQuote>,
}

struct Shared {
    subscriptions: Mutex<HashMap<SocketAddr, Subscription>>,
    known_tickers: HashSet<String>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn main() {
    let tcp_addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| DEFAULT_TCP_ADDR.to_string());

    let known_tickers = match load_tickers_from_str(SERVER_TICKERS) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("failed to load server tickers: {e}");
            std::process::exit(1);
        }
    };

    let tickers_list: Vec<String> = known_tickers.iter().cloned().collect();

    let shared = Arc::new(Shared {
        subscriptions: Mutex::new(HashMap::new()),
        known_tickers,
    });

    let udp = match UdpSocket::bind("127.0.0.1:0") {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("failed to bind UDP socket: {e}");
            std::process::exit(1);
        }
    };
    match udp.local_addr() {
        Ok(addr) => eprintln!("UDP bound on {addr}"),
        Err(e) => eprintln!("warning: could not read local UDP addr: {e}"),
    }

    {
        let shared = Arc::clone(&shared);
        let tickers_list = tickers_list.clone();
        thread::spawn(move || generator_loop(shared, tickers_list));
    }

    {
        let shared = Arc::clone(&shared);
        let udp = Arc::clone(&udp);
        thread::spawn(move || ping_loop(shared, udp));
    }

    let listener = match TcpListener::bind(&tcp_addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("failed to bind TCP {tcp_addr}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("TCP listening on {tcp_addr}");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let shared = Arc::clone(&shared);
                let udp = Arc::clone(&udp);
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream, shared, udp) {
                        eprintln!("client handler error: {e}");
                    }
                });
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
}

fn generator_loop(shared: Arc<Shared>, tickers: Vec<String>) {
    let mut rng = rand::rng();
    let mut prices: HashMap<String, f64> = tickers
        .iter()
        .map(|t| (t.clone(), rng.random_range(50.0..500.0)))
        .collect();

    let interval = Duration::from_millis(QUOTE_INTERVAL_MS);

    loop {
        thread::sleep(interval);

        for ticker in &tickers {
            let price = {
                let current = prices.entry(ticker.clone()).or_insert(100.0);
                let delta: f64 = rng.random_range(-1.5..1.5);
                *current = (*current + delta).max(1.0);
                *current
            };

            let volume = match ticker.as_str() {
                "AAPL" | "MSFT" | "TSLA" => rng.random_range(1000..6000),
                _ => rng.random_range(100..1100),
            };

            let quote = StockQuote {
                ticker: ticker.clone(),
                price,
                volume,
                timestamp_ms: now_ms(),
            };

            let guard = match shared.subscriptions.lock() {
                Ok(g) => g,
                Err(e) => {
                    eprintln!("subscriptions lock poisoned: {e}");
                    continue;
                }
            };

            let dead: Vec<SocketAddr> = guard
                .iter()
                .filter_map(|(addr, sub)| {
                    if !sub.active.load(Ordering::SeqCst) {
                        return Some(*addr);
                    }
                    match sub.tx.send(quote.clone()) {
                        Ok(()) => None,
                        Err(_) => Some(*addr),
                    }
                })
                .collect();
            drop(guard);

            if !dead.is_empty() {
                if let Ok(mut map) = shared.subscriptions.lock() {
                    for addr in dead {
                        map.remove(&addr);
                    }
                }
            }
        }
    }
}

fn ping_loop(shared: Arc<Shared>, udp: Arc<UdpSocket>) {
    let mut buf = [0u8; UDP_RECV_BUF_SIZE];
    loop {
        match udp.recv_from(&mut buf) {
            Ok((n, from)) => {
                let text = String::from_utf8_lossy(&buf[..n]);
                if text.trim() == PING_PAYLOAD {
                    if let Ok(mut map) = shared.subscriptions.lock() {
                        if let Some(sub) = map.get_mut(&from) {
                            sub.last_ping = Instant::now();
                        }
                    }
                }
            }
            Err(e) => {
                eprintln!("UDP recv error: {e}");
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn handle_client(
    stream: TcpStream,
    shared: Arc<Shared>,
    udp: Arc<UdpSocket>,
) -> Result<(), Box<dyn std::error::Error>> {
    let peer = stream.peer_addr().ok();
    eprintln!("TCP connected: {peer:?}");

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream.try_clone()?;

    let mut line = String::new();
    let n = reader.read_line(&mut line)?;
    if n == 0 {
        return Ok(());
    }

    let mut subscribed_udp: Option<SocketAddr> = None;

    let response = match parse_stream_command(line.trim_end(), &shared.known_tickers) {
        Ok(cmd) => {
            let (tx, rx) = mpsc::channel::<StockQuote>();
            let active = Arc::new(AtomicBool::new(true));
            let filter: HashSet<String> = cmd.tickers.iter().cloned().collect();
            let dest = cmd.udp_addr;

            {
                let mut map = shared.subscriptions.lock().map_err(|e| e.to_string())?;
                if let Some(old) = map.insert(
                    dest,
                    Subscription {
                        last_ping: Instant::now(),
                        active: Arc::clone(&active),
                        tx,
                    },
                ) {
                    old.active.store(false, Ordering::SeqCst);
                }
            }

            let shared_stream = Arc::clone(&shared);
            let udp_stream = Arc::clone(&udp);
            thread::spawn(move || {
                udp_stream_loop(shared_stream, udp_stream, dest, filter, rx, active);
            });

            subscribed_udp = Some(dest);
            StreamResponse::Ok
        }
        Err(e) => StreamResponse::Err(e),
    };

    writeln!(writer, "{}", response.to_wire_line())?;
    writer.flush()?;

    if let Some(udp_addr) = subscribed_udp {
        let mut sink = String::new();
        loop {
            sink.clear();
            match reader.read_line(&mut sink) {
                Ok(0) => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }

        if let Ok(mut map) = shared.subscriptions.lock() {
            if let Some(sub) = map.remove(&udp_addr) {
                sub.active.store(false, Ordering::SeqCst);
            }
        }
    }

    eprintln!("TCP closed: {peer:?}");
    Ok(())
}

fn udp_stream_loop(
    shared: Arc<Shared>,
    udp: Arc<UdpSocket>,
    dest: SocketAddr,
    filter: HashSet<String>,
    rx: Receiver<StockQuote>,
    active: Arc<AtomicBool>,
) {
    let timeout = Duration::from_millis(PING_TIMEOUT_MS);
    eprintln!("UDP stream started -> {dest}");

    while active.load(Ordering::SeqCst) {
        let timed_out = shared
            .subscriptions
            .lock()
            .ok()
            .and_then(|map| map.get(&dest).map(|s| s.last_ping.elapsed() > timeout))
            .unwrap_or(true);

        if timed_out {
            eprintln!("PING timeout for {dest}, stopping stream");
            break;
        }

        match rx.recv_timeout(Duration::from_millis(200)) {
            Ok(quote) => {
                if ticker_matches(&quote, &filter) {
                    let payload = format!("{}\n", quote.to_wire_line());
                    if let Err(e) = udp.send_to(payload.as_bytes(), dest) {
                        eprintln!("UDP send to {dest} failed: {e}");
                        break;
                    }
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }

    active.store(false, Ordering::SeqCst);
    if let Ok(mut map) = shared.subscriptions.lock() {
        map.remove(&dest);
    }
    eprintln!("UDP stream stopped -> {dest}");
}
