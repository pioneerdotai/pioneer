//! Divide only unused capacity. Existing charges stay with the leaf that made them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Usage {
    pub ram: u64,
    pub swap: u64,
}
impl Usage {
    pub fn share(self, owners: usize, leaves: usize) -> Self {
        let divisor = (owners as u64) * (leaves as u64);
        Self {
            ram: self.ram / divisor,
            swap: self.swap / divisor,
        }
    }
    pub fn ceiling(self, free: Self) -> Self {
        Self {
            ram: self.ram.saturating_add(free.ram),
            swap: self.swap.saturating_add(free.swap),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_unused_capacity_is_shared() {
        let free = Usage {
            ram: 500,
            swap: 100,
        };
        assert_eq!(free.share(1, 1), free);
        assert_eq!(free.share(2, 10).ram * 10, free.share(2, 1).ram);
        let charged = Usage { ram: 490, swap: 90 };
        assert_eq!(charged.ceiling(Usage::default()), charged);
        assert_eq!(
            charged.ceiling(Usage { ram: 10, swap: 10 }.share(2, 1)),
            Usage { ram: 495, swap: 95 }
        );
    }
}
