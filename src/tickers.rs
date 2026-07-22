use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TickersError {
    Io(String),
    Empty,
}

impl fmt::Display for TickersError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(msg) => write!(f, "failed to read tickers file: {msg}"),
            Self::Empty => write!(f, "tickers file is empty"),
        }
    }
}

impl std::error::Error for TickersError {}

pub fn load_tickers_from_str(contents: &str) -> Result<HashSet<String>, TickersError> {
    let tickers: HashSet<String> = contents
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();

    if tickers.is_empty() {
        Err(TickersError::Empty)
    } else {
        Ok(tickers)
    }
}

pub fn load_tickers_from_path(path: impl AsRef<Path>) -> Result<HashSet<String>, TickersError> {
    let path = path.as_ref();
    let contents = fs::read_to_string(path).map_err(|e| {
        TickersError::Io(format!("{}: {e}", path.display()))
    })?;
    load_tickers_from_str(&contents)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn parse_skips_empty_and_trims() {
        let set = load_tickers_from_str("  AAPL  \n\nMSFT\n  \nTSLA\n").unwrap();
        assert_eq!(set.len(), 3);
        assert!(set.contains("AAPL"));
        assert!(set.contains("MSFT"));
        assert!(set.contains("TSLA"));
    }

    #[test]
    fn empty_file_is_error() {
        assert_eq!(load_tickers_from_str("\n  \n"), Err(TickersError::Empty));
    }

    #[test]
    fn load_from_temp_file() {
        let dir = std::env::temp_dir();
        let path = dir.join("streaming_quotes_tickers_test.txt");
        {
            let mut f = fs::File::create(&path).unwrap();
            writeln!(f, "AAPL").unwrap();
            writeln!(f, "TSLA").unwrap();
        }
        let set = load_tickers_from_path(&path).unwrap();
        assert!(set.contains("AAPL"));
        assert!(set.contains("TSLA"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn missing_file_is_error() {
        let err = load_tickers_from_path("definitely_missing_tickers_12345.txt").unwrap_err();
        match err {
            TickersError::Io(_) => {}
            other => panic!("expected Io, got {other:?}"),
        }
    }
}
