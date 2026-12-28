//! Limits how many connections other devices can have open to this one.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;

/// Most connections from one address.
///
/// A device opens one for the personal scope and one for each room it shares with this one, and
/// for a moment a second one for each when it reconnects.
const MAX_PER_ADDRESS: usize = 64;

/// Most connections from all addresses together.
///
/// macOS lets a process have 256 files open by default, and yoink needs some for other things.
const MAX_TOTAL: usize = 192;

/// How many connections each address has open.
#[derive(Clone, Default)]
pub(crate) struct InboundSlots(Arc<Mutex<HashMap<IpAddr, usize>>>);

/// The right to one connection, given back when dropped.
pub(crate) struct InboundSlot {
    slots: InboundSlots,
    address: IpAddr,
}

impl InboundSlots {
    /// A slot for a connection from `address`, or `None` when that address or all of them
    /// together have as many as they may.
    pub(crate) fn claim(&self, address: IpAddr) -> Option<InboundSlot> {
        // A dual-stack socket reports an IPv4 client as an IPv6 address.
        let address = address.to_canonical();
        let mut open = self.0.lock();
        let total: usize = open.values().sum();
        let from_address = open.get(&address).copied().unwrap_or(0);
        if total >= MAX_TOTAL || from_address >= MAX_PER_ADDRESS {
            return None;
        }
        open.insert(address, from_address + 1);
        Some(InboundSlot {
            slots: self.clone(),
            address,
        })
    }
}

impl Drop for InboundSlot {
    fn drop(&mut self) {
        let mut open = self.slots.0.lock();
        if let Some(count) = open.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.address);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn address(host: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(192, 168, 1, host))
    }

    #[test]
    fn an_address_that_uses_up_its_slots_leaves_the_others_theirs() {
        let slots = InboundSlots::default();
        let mut held: Vec<_> = (0..MAX_PER_ADDRESS)
            .map(|_| slots.claim(address(1)).unwrap())
            .collect();
        assert!(slots.claim(address(1)).is_none());
        assert!(slots.claim(address(2)).is_some());

        held.pop();
        assert!(slots.claim(address(1)).is_some());
    }

    #[test]
    fn all_addresses_together_are_limited() {
        let slots = InboundSlots::default();
        {
            let _held: Vec<_> = (0..=u8::MAX)
                .take(MAX_TOTAL)
                .map(|host| slots.claim(address(host)).unwrap())
                .collect();
            assert!(slots.claim(IpAddr::V4(Ipv4Addr::LOCALHOST)).is_none());
        }
        assert!(slots.0.lock().is_empty());
    }

    #[test]
    fn an_ipv4_address_is_the_same_on_a_dual_stack_socket() {
        let slots = InboundSlots::default();
        let _held: Vec<_> = (0..MAX_PER_ADDRESS)
            .map(|_| slots.claim(address(1)).unwrap())
            .collect();
        let mapped = Ipv4Addr::new(192, 168, 1, 1).to_ipv6_mapped();
        assert!(slots.claim(IpAddr::V6(mapped)).is_none());
    }
}
