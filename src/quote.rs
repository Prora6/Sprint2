use std::collections::HashSet;
use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuoteError {
    WrongFieldCount,
    EmptyTicker,
    InvalidPrice,
    InvalidVolume,
    InvalidTimestamp,
    SpacesInFields,
}

impl fmt::Display for QuoteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WrongFieldCount => write!(f, "expected 4 fields separated by '|'"),
            Self::EmptyTicker => write!(f, "ticker must not be empty"),
            Self::InvalidPrice => write!(f, "invalid price"),
            Self::InvalidVolume => write!(f, "invalid volume"),
            Self::InvalidTimestamp => write!(f, "invalid timestamp_ms"),
            Self::SpacesInFields => write!(f, "spaces inside fields are not allowed"),
        }
    }
}

impl std::error::Error for QuoteError {}

impl StockQuote {
    pub fn to_wire_line(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.ticker, self.price, self.volume, self.timestamp_ms
        )
    }

    pub fn from_wire_line(line: &str) -> Result<Self, QuoteError> {
        let line = line.trim_end_matches(['\r', '\n']);
        if line.contains(' ') {
            return Err(QuoteError::SpacesInFields);
        }

        let parts: Vec<&str> = line.split('|').collect();
        if parts.len() != 4 {
            return Err(QuoteError::WrongFieldCount);
        }

        let ticker = parts[0];
        if ticker.is_empty() {
            return Err(QuoteError::EmptyTicker);
        }

        let price: f64 = parts[1].parse().map_err(|_| QuoteError::InvalidPrice)?;
        if !price.is_finite() {
            return Err(QuoteError::InvalidPrice);
        }

        let volume: u32 = parts[2].parse().map_err(|_| QuoteError::InvalidVolume)?;
        let timestamp_ms: u64 = parts[3]
            .parse()
            .map_err(|_| QuoteError::InvalidTimestamp)?;

        Ok(Self {
            ticker: ticker.to_string(),
            price,
            volume,
            timestamp_ms,
        })
    }
}

pub fn ticker_matches(quote: &StockQuote, filter: &HashSet<String>) -> bool {
    filter.contains(&quote.ticker)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_wire_line() {
        let q = StockQuote {
            ticker: "AAPL".into(),
            price: 190.5,
            volume: 1500,
            timestamp_ms: 1_700_000_000_000,
        };
        let line = q.to_wire_line();
        let parsed = StockQuote::from_wire_line(&line).expect("parse");
        assert_eq!(parsed, q);
    }

    #[test]
    fn from_wire_line_rejects_bad_field_count() {
        assert_eq!(
            StockQuote::from_wire_line("AAPL|1.0|10"),
            Err(QuoteError::WrongFieldCount)
        );
        assert_eq!(
            StockQuote::from_wire_line("AAPL|1.0|10|1|extra"),
            Err(QuoteError::WrongFieldCount)
        );
    }

    #[test]
    fn from_wire_line_rejects_spaces() {
        assert_eq!(
            StockQuote::from_wire_line("AA PL|1.0|10|1"),
            Err(QuoteError::SpacesInFields)
        );
    }

    #[test]
    fn ticker_filter_matches() {
        let q = StockQuote {
            ticker: "TSLA".into(),
            price: 1.0,
            volume: 1,
            timestamp_ms: 1,
        };
        let mut filter = HashSet::new();
        filter.insert("AAPL".into());
        assert!(!ticker_matches(&q, &filter));
        filter.insert("TSLA".into());
        assert!(ticker_matches(&q, &filter));
    }
}
