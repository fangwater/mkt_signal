//! 每个订单槽一个归因状态。实际仓位只由外部累计成交账本推进。
//! 所有方法只操作固定大小的值，不拥有字符串、日志、文件或共享锁。
use crate::decision::{Action, Key, Version};

#[derive(Clone, Copy, Debug)]
enum Pending {
    Place,
    Amend { key: Key, price: f64 },
    Cancel(Key),
    None,
}

#[derive(Clone, Copy, Debug)]
pub struct OrderLink {
    effective: Key,
    price: f64,
    version: Version,
    pending: Pending,
    last_decision: u64,
    terminal: bool,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Ack {
    /// 受理或未决状态，不切换版本。
    Pending,
    /// 交易所已确认或查单已核实的有效委托价。
    Live(f64),
    Done,
}
#[derive(Clone, Copy, Debug)]
pub struct Receipt {
    pub before: Version,
    pub effective: Version,
    /// 有成交且改单结果不明时保留空值，不能把成交归给任一版本。
    pub price_key: Option<Key>,
    pub cancel: Option<Key>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkError {
    BadKey,
    WrongOrder,
    StaleVersion,
    BadPrice,
    Pending,
    Terminal,
}
impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "order link {self:?}")
    }
}
impl std::error::Error for LinkError {}
impl OrderLink {
    pub fn open(key: Key, price: f64) -> Result<Self, LinkError> {
        if key.action != Action::Place || key.version != 1 || !key.valid() {
            return Err(LinkError::BadKey);
        }
        if !price.is_finite() || price <= 0. {
            return Err(LinkError::BadPrice);
        }
        Ok(Self {
            effective: key,
            price,
            version: Version::first(key.order, key.decision),
            pending: Pending::Place,
            last_decision: key.decision,
            terminal: false,
        })
    }
    pub fn version(&self) -> Version {
        self.version
    }
    /// 仅允许构造当前在途的那次动作，旧版本、旧撤单和已终结订单均无效。
    pub fn pending_key(&self) -> Option<Key> {
        match self.pending {
            Pending::Place => Some(self.effective),
            Pending::Amend { key, .. } | Pending::Cancel(key) => Some(key),
            Pending::None => None,
        }
    }
    pub fn effective(&self) -> Key {
        self.effective
    }
    pub fn price(&self) -> f64 {
        self.price
    }
    pub fn command(&mut self, k: Key, proposed: Option<f64>) -> Result<(), LinkError> {
        if self.terminal {
            return Err(LinkError::Terminal);
        }
        if !matches!(self.pending, Pending::None) {
            return Err(LinkError::Pending);
        }
        let e = self.effective;
        if (
            k.run,
            k.order,
            k.asset,
            k.venue,
            k.side,
            k.role,
            k.opened_by,
            k.source,
            k.revision,
        ) != (
            e.run,
            e.order,
            e.asset,
            e.venue,
            e.side,
            e.role,
            e.opened_by,
            e.source,
            e.revision,
        ) {
            return Err(LinkError::WrongOrder);
        }
        if k.version != self.version.number || k.decision <= self.last_decision {
            return Err(LinkError::StaleVersion);
        }
        if !k.valid() {
            return Err(LinkError::BadKey);
        }
        let next = match (k.action, proposed) {
            (Action::Amend, Some(price))
                if price.is_finite() && price > 0. && price != self.price =>
            {
                Pending::Amend { key: k, price }
            }
            (Action::Cancel, None) => Pending::Cancel(k),
            (Action::Retain, None) => Pending::None,
            _ => return Err(LinkError::BadPrice),
        };
        self.last_decision = k.decision;
        self.pending = next;
        Ok(())
    }
    pub fn report(&mut self, ack: Ack, has_fill: bool) -> Result<Receipt, LinkError> {
        if self.terminal {
            return Err(LinkError::Terminal);
        }
        let before = self.version;
        let cancel = if let Pending::Cancel(k) = self.pending {
            Some(k)
        } else {
            None
        };
        let ambiguous = has_fill && matches!(self.pending, Pending::Amend { .. });
        match ack {
            Ack::Pending => {}
            Ack::Done => {
                self.terminal = true;
                self.pending = Pending::None;
            }
            Ack::Live(actual) => {
                if actual != self.price {
                    let Pending::Amend { key, price } = self.pending else {
                        return Err(LinkError::BadPrice);
                    };
                    if price != actual {
                        return Err(LinkError::BadPrice);
                    }
                    self.version = self
                        .version
                        .amended(key.decision)
                        .ok_or(LinkError::StaleVersion)?;
                    self.effective = key;
                    self.price = actual;
                }
                self.pending = Pending::None;
            }
        }
        Ok(Receipt {
            before,
            effective: self.version,
            price_key: (!ambiguous).then_some(self.effective),
            cancel,
        })
    }
}
