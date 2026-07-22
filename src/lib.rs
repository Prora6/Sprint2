pub mod protocol;
pub mod quote;
pub mod tickers;

pub use protocol::{parse_stream_command, StreamCommand, StreamError, StreamResponse};
pub use quote::{ticker_matches, QuoteError, StockQuote};
pub use tickers::{load_tickers_from_path, load_tickers_from_str, TickersError};

pub const DEFAULT_TCP_ADDR: &str = "127.0.0.1:7878";
pub const QUOTE_INTERVAL_MS: u64 = 200;
pub const PING_INTERVAL_MS: u64 = 2_000;
pub const PING_TIMEOUT_MS: u64 = 5_000;
pub const UDP_RECV_BUF_SIZE: usize = 2048;
pub const PING_PAYLOAD: &str = "PING";
