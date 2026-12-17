//! Browser grants and serialized transport policy, independent of HTTP.
#[cfg(test)]
mod tests;
use super::*;
const RECEIPTS_PER_POLL: usize = 32;

/// A station-authenticated, port-specific decision for this browser.
#[derive(Clone, Copy)]
pub struct Scope<'a> {
    pub principal: &'a BrowserPrincipal,
    pub port: Id,
    pub listen: bool,
    pub ptt: bool,
}
impl Scope<'_> {
    fn authorize(
        &self,
        principal: &BrowserPrincipal,
        port: Id,
        direction: Direction,
    ) -> Result<(), Fault> {
        if self.principal == principal
            && self.port == port
            && self.listen
            && (direction == Direction::ReceiveOnly || self.ptt)
        {
            Ok(())
        } else {
            Err(Fault::Forbidden)
        }
    }
}

pub struct Signaling {
    book: Book,
    transport: Box<dyn Transport>,
}
impl Signaling {
    pub fn new(transport: Box<dyn Transport>) -> Self {
        Self {
            book: Book::default(),
            transport,
        }
    }
    /// Update just the affected principal and port. Revalidation cannot renew a session.
    pub fn revalidate(&mut self, scope: Scope<'_>, live: &Observed, now: Instant) {
        for row in self
            .book
            .0
            .values_mut()
            .filter(|row| row.key.port == scope.port && row.principal == *scope.principal)
        {
            if scope
                .authorize(&row.principal, row.key.port, row.direction)
                .is_err()
            {
                row.close();
            }
        }
        self.sweep(live, now);
    }
    pub fn open(
        &mut self,
        access: Access<'_>,
        scope: Scope<'_>,
        port: Id,
        direction: Direction,
        sdp: SecretBytes,
    ) -> Result<WorkKey, Fault> {
        let (revision, station) = active_owner(access.active, port)?;
        let approval = self.approve(access, scope, port, direction, revision, station)?;
        let work = self.book.offer(access, port, direction, approval, sdp)?;
        let key = work.key;
        self.offer(work, revision, station, approval.until)?;
        Ok(key)
    }
    pub fn candidate(
        &mut self,
        access: Access<'_>,
        key: WorkKey,
        sequence: usize,
        contents: Option<SecretBytes>,
    ) -> Result<(), Fault> {
        self.book
            .candidate(access, key, sequence, contents, |work| {
                self.transport.candidate(work)
            })
    }
    pub fn close(&mut self, access: Access<'_>, key: WorkKey) -> Result<(), Fault> {
        self.book.close(access, key)?;
        self.sweep(access.active, access.now);
        Ok(())
    }
    pub fn binding(&mut self, access: Access<'_>, key: WorkKey) -> Result<Id, Fault> {
        Ok(self.book.owned(access, key)?.binding)
    }
    pub fn current_key(
        &mut self,
        access: Access<'_>,
        port: Id,
        session: Id,
    ) -> Result<WorkKey, Fault> {
        self.book.current_key(access, port, session)
    }
    pub fn state(&mut self, access: Access<'_>, key: WorkKey) -> Result<&State, Fault> {
        self.book.state(access, key)
    }
    pub fn local_candidates(
        &mut self,
        access: Access<'_>,
        key: WorkKey,
    ) -> Result<&[Option<SecretBytes>], Fault> {
        self.book.local_candidates(access, key)
    }
    /// Advance provider receipts without holding up the next management request.
    pub fn poll(&mut self, live: &Observed, now: Instant) -> bool {
        self.sweep(live, now);
        let mut progressed = false;
        for _ in 0..RECEIPTS_PER_POLL {
            let Some(result) = self.transport.next_receipt() else {
                break;
            };
            progressed = true;
            let (key, applied) = match result {
                Receipt::Answer { key, sdp } => (key, self.book.answer_ready(key, live, now, sdp)),
                Receipt::LocalCandidate {
                    key,
                    sequence,
                    contents,
                } => (
                    key,
                    self.book
                        .local_candidate(key, live, now, sequence, contents),
                ),
                Receipt::CandidateAccepted(key) => {
                    (key.offer, self.book.acknowledge_candidate(key, live, now))
                }
                Receipt::Attached(key) => (key, self.book.activate(key, live, now)),
                Receipt::Closed(key) => (key, self.book.revoke(key)),
            };
            if applied.is_err() {
                // A stale generation cannot revoke the current one.
                let _ = self.book.revoke(key);
            }
        }
        if progressed {
            self.sweep(live, now);
        }
        progressed
    }

    fn sweep(&mut self, live: &Observed, now: Instant) {
        self.book.sweep(live, now, |key| self.transport.close(key));
    }

    fn approve(
        &mut self,
        access: Access<'_>,
        scope: Scope<'_>,
        port: Id,
        direction: Direction,
        revision: &str,
        station: u64,
    ) -> Result<Approval, Fault> {
        scope.authorize(access.principal, port, direction)?;
        self.transport.approve(
            access.principal,
            port,
            direction,
            revision,
            station,
            access.now,
        )
    }

    fn offer(
        &mut self,
        work: OfferWork,
        revision: &str,
        station: u64,
        until: Instant,
    ) -> Result<(), Fault> {
        let key = work.key;
        self.transport
            .offer(work, revision, station, until)
            .inspect_err(|_| {
                let _ = self.book.revoke(key);
            })
    }

    pub fn update(
        &mut self,
        access: Access<'_>,
        scope: Scope<'_>,
        key: WorkKey,
        sdp: Option<SecretBytes>,
    ) -> Result<WorkKey, Fault> {
        let direction = self.book.direction(access, key)?;
        let (revision, station) = active_owner(access.active, key.port)?;
        let approval = self
            .approve(access, scope, key.port, direction, revision, station)
            .inspect_err(|_| {
                let _ = self.book.revoke(key);
            })?;
        if let Some(sdp) = sdp {
            let next = self.book.restart(access, key, approval, sdp)?;
            let next_key = next.key;
            self.transport
                .restart(key, next, approval.until)
                .inspect_err(|_| {
                    self.transport.close(key);
                    let _ = self.book.revoke(next_key);
                })?;
            Ok(next_key)
        } else {
            self.book.renew(access, key, approval)?;
            self.transport.renew(key, approval.until).inspect_err(|_| {
                let _ = self.book.revoke(key);
            })?;
            Ok(key)
        }
    }
}
impl Drop for Signaling {
    fn drop(&mut self) {
        for session in self.book.0.values().filter(|row| !row.retired) {
            self.transport.close(session.key);
        }
    }
}

fn active_owner(live: &Observed, port: Id) -> Result<(&str, u64), Fault> {
    if !live.status_ready {
        return Err(Fault::Unavailable);
    }
    Ok((
        live.active_revision.as_deref().ok_or(Fault::Unavailable)?,
        *live.owners.get(&port).ok_or(Fault::Unavailable)?,
    ))
}
