use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamCommand {
    pub udp_addr: SocketAddr,
    pub tickers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    InvalidCommand,
    InvalidUdpAddress,
    EmptyTickerList,
    UnknownTicker(String),
}

impl StreamError {
    pub fn as_response_line(&self) -> String {
        match self {
            Self::InvalidCommand => "ERR invalid command".to_string(),
            Self::InvalidUdpAddress => "ERR invalid udp address".to_string(),
            Self::EmptyTickerList => "ERR empty ticker list".to_string(),
            Self::UnknownTicker(t) => format!("ERR unknown ticker: {t}"),
        }
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_response_line())
    }
}

impl std::error::Error for StreamError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamResponse {
    Ok,
    Err(StreamError),
}

impl StreamResponse {
    pub fn to_wire_line(&self) -> String {
        match self {
            Self::Ok => "OK".to_string(),
            Self::Err(e) => e.as_response_line(),
        }
    }
}

pub fn parse_stream_command(
    line: &str,
    known_tickers: &HashSet<String>,
) -> Result<StreamCommand, StreamError> {
    let line = line.trim();
    if line.is_empty() {
        return Err(StreamError::InvalidCommand);
    }

    let mut parts = line.split_whitespace();
    let cmd = parts.next().ok_or(StreamError::InvalidCommand)?;
    if !cmd.eq_ignore_ascii_case("STREAM") {
        return Err(StreamError::InvalidCommand);
    }

    let addr_raw = parts.next().ok_or(StreamError::InvalidCommand)?;
    let tickers_raw = parts.next().ok_or(StreamError::InvalidCommand)?;

    if parts.next().is_some() {
        return Err(StreamError::InvalidCommand);
    }

    let udp_addr: SocketAddr = addr_raw
        .parse()
        .map_err(|_| StreamError::InvalidUdpAddress)?;

    let tickers: Vec<String> = tickers_raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();

    if tickers.is_empty() {
        return Err(StreamError::EmptyTickerList);
    }

    for ticker in &tickers {
        if ticker.contains(' ') {
            return Err(StreamError::InvalidCommand);
        }
        if !known_tickers.contains(ticker) {
            return Err(StreamError::UnknownTicker(ticker.clone()));
        }
    }

    Ok(StreamCommand { udp_addr, tickers })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn known() -> HashSet<String> {
        ["AAPL", "MSFT", "TSLA"]
            .into_iter()
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn parse_ok() {
        let cmd = parse_stream_command("STREAM 127.0.0.1:9000 AAPL,TSLA", &known()).unwrap();
        assert_eq!(cmd.udp_addr, "127.0.0.1:9000".parse().unwrap());
        assert_eq!(cmd.tickers, vec!["AAPL".to_string(), "TSLA".to_string()]);
    }

    #[test]
    fn err_invalid_command() {
        assert_eq!(
            parse_stream_command("GARBAGE", &known()),
            Err(StreamError::InvalidCommand)
        );
        assert_eq!(
            parse_stream_command("STREAM", &known()),
            Err(StreamError::InvalidCommand)
        );
    }

    #[test]
    fn err_invalid_udp_address() {
        assert_eq!(
            parse_stream_command("STREAM not-an-addr AAPL", &known()),
            Err(StreamError::InvalidUdpAddress)
        );
    }

    #[test]
    fn err_empty_ticker_list() {
        assert_eq!(
            parse_stream_command("STREAM 127.0.0.1:9000 ,,,", &known()),
            Err(StreamError::EmptyTickerList)
        );
    }

    #[test]
    fn err_unknown_ticker() {
        assert_eq!(
            parse_stream_command("STREAM 127.0.0.1:9000 AAPL,ZZZZ", &known()),
            Err(StreamError::UnknownTicker("ZZZZ".into()))
        );
    }

    #[test]
    fn response_wire_lines() {
        assert_eq!(StreamResponse::Ok.to_wire_line(), "OK");
        assert_eq!(
            StreamResponse::Err(StreamError::InvalidCommand).to_wire_line(),
            "ERR invalid command"
        );
        assert_eq!(
            StreamResponse::Err(StreamError::UnknownTicker("FOO".into())).to_wire_line(),
            "ERR unknown ticker: FOO"
        );
    }
}
