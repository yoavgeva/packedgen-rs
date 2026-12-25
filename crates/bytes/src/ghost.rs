//! Fingerprints of the keys the probation ring evicted unread. A key that
//! returns while its fingerprint is still here skips probation.

/// One 16-bit fingerprint per lane; a newer key replaces an older one that
/// shares its lane.
#[derive(Debug, Default)]
pub(crate) struct Ghost(Box<[u16]>);

/// The lane and the fingerprint of a key, from separate bits of its hash.
fn split(hash: u64) -> (u64, u16) {
    let [.., high, low] = hash.to_be_bytes();
    (hash >> 16, u16::from_be_bytes([high, low]).max(1))
}

impl Ghost {
    /// Room for `lanes` fingerprints, or `None` if the system refuses it.
    pub(crate) fn new(lanes: usize) -> Option<Self> {
        bytemuck::allocation::try_zeroed_slice_box(lanes)
            .map(Self)
            .ok()
    }

    /// The bytes that `lanes` fingerprints take.
    pub(crate) fn bytes_for(lanes: usize) -> usize {
        lanes.saturating_mul(size_of::<u16>())
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&*self.0)
    }

    fn lane(&self, bits: u64) -> usize {
        let lanes = u64::try_from(self.0.len()).unwrap_or(0);
        usize::try_from((bits & 0xffff_ffff).wrapping_mul(lanes) >> 32).unwrap_or(0)
    }

    pub(crate) fn remember(&mut self, hash: u64) {
        let (bits, fingerprint) = split(hash);
        let lane = self.lane(bits);
        if let Some(lane) = self.0.get_mut(lane) {
            *lane = fingerprint;
        }
    }

    /// Whether the key was remembered. It is forgotten.
    pub(crate) fn recall(&mut self, hash: u64) -> bool {
        let (bits, fingerprint) = split(hash);
        let lane = self.lane(bits);
        self.0.get_mut(lane).is_some_and(|lane| {
            let same = *lane == fingerprint;
            if same {
                *lane = 0;
            }
            same
        })
    }

    pub(crate) fn clear(&mut self) {
        self.0.fill(0);
    }
}
