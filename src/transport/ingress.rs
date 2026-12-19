//! Keep decoded samples bound to the talk lease and their original source time.
use super::*;
use rptadv_endpoint_audio::{AudioSpan, LinkAudioConsumer, LinkAudioProducer, LinkAudioQueue};

#[derive(Default)]
pub(super) struct Gate {
    pub muted: AtomicBool,
    // Unmuting allows a new request. It cannot reopen an existing talk.
    pub interrupted: AtomicBool,
    pub epoch: AtomicU64,
    pub hard_stop: AtomicU64,
    pub until: AtomicU64,
}

impl Gate {
    pub fn revoke(&self) {
        self.suspend_samples();
        self.hard_stop.fetch_add(1, Ordering::AcqRel);
    }

    pub fn suspend_samples(&self) {
        self.until.store(0, Ordering::Release);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }
}

pub(super) struct Ingress {
    pub gate: Arc<Gate>,
    output: LinkAudioProducer,
    #[cfg(test)]
    publications: u64,
    #[cfg(test)]
    last_publication: Option<u64>,
}

impl Ingress {
    pub fn open(capacity: usize, spans: usize) -> (Self, LinkAudioConsumer) {
        let (output, reader) = LinkAudioQueue::new(capacity, spans)
            .expect("nonzero PCM capacities")
            .into_endpoints();
        (
            Self {
                output,
                gate: Arc::default(),
                #[cfg(test)]
                publications: 0,
                #[cfg(test)]
                last_publication: None,
            },
            reader,
        )
    }

    pub fn revoke(&self) {
        self.gate.revoke();
    }

    pub fn suspend_samples(&self) {
        self.gate.suspend_samples();
    }

    pub fn set_deadline(&self, until: u64) {
        if !self.rx_muted() {
            self.gate.until.store(until, Ordering::Release);
        }
    }

    pub fn rx_muted(&self) -> bool {
        self.gate.muted.load(Ordering::Acquire) || self.gate.interrupted.load(Ordering::Acquire)
    }

    // The serialized receiver calls this only after releasing its previous talk.
    pub fn begin_talk(&self) -> bool {
        self.gate.interrupted.store(false, Ordering::Release);
        !self.rx_muted()
    }

    pub fn receive_epoch(&self) -> u64 {
        self.gate.epoch.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub fn pcm_epoch(&self) -> u64 {
        self.publications
    }

    #[cfg(test)]
    pub fn radio_keyed(&self) -> bool {
        !self.rx_muted()
            && self.gate.until.load(Ordering::Acquire) != 0
            && self.last_publication == Some(self.receive_epoch())
    }

    pub fn write(
        &mut self,
        pcm: &[f32],
        generation: u64,
        source_start: u64,
        born_ns: u64,
    ) -> usize {
        let stream = self.receive_epoch();
        let deadline = self.gate.until.load(Ordering::Acquire);
        if self.rx_muted() || deadline == 0 {
            return 0;
        }
        let span = AudioSpan {
            generation,
            source_start,
            born_ns: Some(born_ns),
            stream,
            // Each timing lease is a distinct burst, even when two leases
            // belong to the same talker and use contiguous sample positions.
            burst: deadline,
        };
        let count = pcm.len() - self.output.write(span, pcm);
        #[cfg(test)]
        if count != 0 {
            self.publications += 1;
            self.last_publication = Some(stream);
        }
        count
    }
}
