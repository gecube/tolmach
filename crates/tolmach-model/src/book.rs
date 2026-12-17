//! Price-level order book, rebuilt from full refreshes (35=W) and increments (35=X).

use std::collections::BTreeMap;

use rust_decimal::Decimal;

use crate::md::Level;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BookSide {
    Bid,
    Ask,
}

/// One aggregated price level change, as FIX MDUpdateAction expresses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LevelUpdate {
    /// New or Change: set the size at this price.
    Set { side: BookSide, price: Decimal, size: Decimal },
    /// Delete the level at this price.
    Delete { side: BookSide, price: Decimal },
}

/// Aggregated book. Bids high to low, asks low to high.
#[derive(Clone, Debug, Default)]
pub struct Book {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl Book {
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces the whole book (full refresh).
    pub fn replace(&mut self, levels: impl IntoIterator<Item = (BookSide, Decimal, Decimal)>) {
        self.bids.clear();
        self.asks.clear();
        for (side, price, size) in levels {
            self.apply(LevelUpdate::Set { side, price, size });
        }
    }

    pub fn apply(&mut self, u: LevelUpdate) {
        match u {
            LevelUpdate::Set { side, price, size } if size.is_zero() => self.apply(LevelUpdate::Delete { side, price }),
            LevelUpdate::Set { side, price, size } => {
                self.side_mut(side).insert(price, size);
            }
            LevelUpdate::Delete { side, price } => {
                self.side_mut(side).remove(&price);
            }
        }
    }

    fn side_mut(&mut self, s: BookSide) -> &mut BTreeMap<Decimal, Decimal> {
        match s {
            BookSide::Bid => &mut self.bids,
            BookSide::Ask => &mut self.asks,
        }
    }

    pub fn best_bid(&self) -> Option<Level> {
        self.bids.iter().next_back().map(|(p, s)| Level { price: *p, size: Some(*s) })
    }

    pub fn best_ask(&self) -> Option<Level> {
        self.asks.iter().next().map(|(p, s)| Level { price: *p, size: Some(*s) })
    }

    /// Up to `n` levels per side, best first.
    pub fn depth(&self, n: usize) -> (Vec<Level>, Vec<Level>) {
        let bids = self.bids.iter().rev().take(n).map(|(p, s)| Level { price: *p, size: Some(*s) }).collect();
        let asks = self.asks.iter().take(n).map(|(p, s)| Level { price: *p, size: Some(*s) }).collect();
        (bids, asks)
    }

    pub fn is_crossed(&self) -> bool {
        matches!((self.best_bid(), self.best_ask()), (Some(b), Some(a)) if b.price >= a.price)
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn snapshot_then_increments() {
        let mut b = Book::new();
        b.replace([
            (BookSide::Bid, dec!(1.0676), dec!(1)),
            (BookSide::Bid, dec!(1.0677), dec!(2)),
            (BookSide::Ask, dec!(1.0678), dec!(3)),
            (BookSide::Ask, dec!(1.0680), dec!(4)),
        ]);
        assert_eq!(b.best_bid().unwrap().price, dec!(1.0677));
        assert_eq!(b.best_ask().unwrap().price, dec!(1.0678));
        b.apply(LevelUpdate::Delete { side: BookSide::Ask, price: dec!(1.0678) });
        b.apply(LevelUpdate::Set { side: BookSide::Bid, price: dec!(1.0677), size: dec!(0) });
        assert_eq!(b.best_ask().unwrap().price, dec!(1.0680));
        assert_eq!(b.best_bid().unwrap().price, dec!(1.0676));
        let (bids, asks) = b.depth(5);
        assert_eq!((bids.len(), asks.len()), (1, 1));
        assert!(!b.is_crossed());
    }
}
