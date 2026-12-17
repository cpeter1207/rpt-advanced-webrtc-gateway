use super::*;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
fn material(bytes: &[u8]) -> SecretBytes {
    SecretBytes::new(bytes.to_vec())
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dispatch {
    StationCheck,
    Offer,
    Candidate,
    Restart,
    Renew,
}

#[derive(Default)]
struct AsyncFixture {
    receipts: std::collections::VecDeque<Receipt>,
    submissions: usize,
    candidate_full: bool,
    offers: Vec<WorkKey>,
    offered_directions: Vec<Direction>,
    renewed: Vec<WorkKey>,
    restarted: Vec<(WorkKey, WorkKey)>,
    closed: Vec<WorkKey>,
    reject: Option<Dispatch>,
}

impl AsyncFixture {
    fn dispatch(&mut self, operation: Dispatch) -> Result<(), Fault> {
        if self.reject.take_if(|action| *action == operation).is_some() {
            return Err(Fault::Unavailable);
        }
        Ok(())
    }
}

struct FixtureTransport(std::sync::Arc<std::sync::Mutex<AsyncFixture>>);
impl Transport for FixtureTransport {
    fn approve(
        &mut self,
        _: &BrowserPrincipal,
        _: Id,
        direction: Direction,
        revision: &str,
        station_generation: u64,
        now: Instant,
    ) -> Result<Approval, Fault> {
        assert_eq!((revision, station_generation), ("active", 41));
        self.0.lock().unwrap().dispatch(Dispatch::StationCheck)?;
        Ok(Approval {
            direction,
            until: now + Duration::from_secs(20),
        })
    }

    fn offer(
        &mut self,
        work: OfferWork,
        revision: &str,
        station_generation: u64,
        _: Instant,
    ) -> Result<(), Fault> {
        assert_eq!((revision, station_generation), ("active", 41));
        assert_eq!(work.sdp.expose_bytes(), b"v=0");
        let key = work.key;
        let mut fixture = self.0.lock().unwrap();
        fixture.offers.push(key);
        fixture.offered_directions.push(work.direction);
        fixture.dispatch(Dispatch::Offer)?;
        fixture.receipts.extend([
            Receipt::Answer {
                key,
                sdp: material(b"v=0\r\n"),
            },
            Receipt::LocalCandidate {
                key,
                sequence: 0,
                contents: Some(material(b"candidate:local")),
            },
            Receipt::LocalCandidate {
                key,
                sequence: 1,
                contents: None,
            },
        ]);
        Ok(())
    }

    fn restart(&mut self, previous: WorkKey, work: OfferWork, until: Instant) -> Result<(), Fault> {
        {
            let mut fixture = self.0.lock().unwrap();
            fixture.restarted.push((previous, work.key));
            fixture.dispatch(Dispatch::Restart)?;
        }
        self.offer(work, "active", 41, until)
    }

    fn candidate(&mut self, work: CandidateWork) -> Result<bool, Fault> {
        assert_eq!(work.contents.unwrap().expose_bytes(), b"candidate:remote");
        let mut fixture = self.0.lock().unwrap();
        fixture.submissions += 1;
        fixture.dispatch(Dispatch::Candidate)?;
        if std::mem::take(&mut fixture.candidate_full) {
            return Ok(false);
        }
        fixture
            .receipts
            .push_back(Receipt::CandidateAccepted(work.key));
        Ok(true)
    }

    fn renew(&mut self, key: WorkKey, _: Instant) -> Result<(), Fault> {
        let mut fixture = self.0.lock().unwrap();
        fixture.renewed.push(key);
        fixture.dispatch(Dispatch::Renew)
    }

    fn close(&mut self, key: WorkKey) {
        let mut fixture = self.0.lock().unwrap();
        fixture.closed.push(key);
        fixture.receipts.push_back(Receipt::Closed(key));
    }

    fn next_receipt(&mut self) -> Option<Receipt> {
        self.0.lock().unwrap().receipts.pop_front()
    }
}
#[test]
fn webrtc_requires_the_port_grant_for_each_media_direction() {
    check_webrtc_port_grants(false);
}

#[test]
fn webrtc_keeps_a_session_when_revalidating_an_unchanged_port_grant() {
    check_webrtc_port_grants(true);
}

fn check_webrtc_port_grants(retain_listener: bool) {
    let port = fresh().unwrap();
    let fixture = Arc::new(Mutex::new(AsyncFixture::default()));
    let mut signaling = Signaling::new(Box::new(FixtureTransport(fixture.clone())));
    let live = Observed {
        status_ready: true,
        active_revision: Some("active".into()),
        owners: [(port, 41)].into(),
    };
    let listener = BrowserPrincipal(fresh().unwrap());
    let operator = BrowserPrincipal(fresh().unwrap());
    let scope = Scope {
        principal: &listener,
        port,
        listen: true,
        ptt: false,
    };
    let now = Instant::now();
    let access = Access {
        principal: &listener,
        active: &live,
        now,
    };
    let offline = Observed {
        status_ready: false,
        ..live.clone()
    };
    let unavailable = Access {
        active: &offline,
        ..access
    };
    assert_eq!(
        signaling.open(
            unavailable,
            scope,
            port,
            Direction::ReceiveOnly,
            material(b"v=0")
        ),
        Err(Fault::Unavailable)
    );
    assert!(fixture.lock().unwrap().offers.is_empty());
    let key = signaling
        .open(
            access,
            scope,
            port,
            Direction::ReceiveOnly,
            material(b"v=0"),
        )
        .unwrap();
    for unrelated in [
        Scope {
            principal: &operator,
            ..scope
        },
        Scope {
            port: fresh().unwrap(),
            ..scope
        },
    ] {
        signaling.revalidate(
            Scope {
                listen: false,
                ..unrelated
            },
            &live,
            now,
        );
        assert!(matches!(
            signaling.state(access, key),
            Ok(State::Pending(_))
        ));
    }
    signaling.revalidate(
        Scope {
            listen: retain_listener,
            ..scope
        },
        &live,
        now,
    );
    signaling.poll(&live, now);
    assert_eq!(
        matches!(
            signaling.book.state(access, key).unwrap(),
            State::Pending(Some(_))
        ),
        retain_listener
    );
    assert_eq!(
        signaling.open(access, scope, port, Direction::Transceive, material(b"v=0")),
        Err(Fault::Forbidden)
    );
    let op = Scope {
        principal: &operator,
        ptt: true,
        ..scope
    };
    signaling
        .open(
            Access {
                principal: &operator,
                ..access
            },
            op,
            port,
            Direction::Transceive,
            material(b"v=0"),
        )
        .unwrap();
    for wrong in [
        Scope {
            port: fresh().unwrap(),
            ..scope
        },
        op,
        Scope {
            listen: false,
            ptt: true,
            ..scope
        },
    ] {
        assert_eq!(
            signaling.open(
                access,
                wrong,
                port,
                Direction::ReceiveOnly,
                material(b"v=0")
            ),
            Err(Fault::Forbidden)
        );
    }
    let provider = fixture.lock().unwrap();
    assert_eq!(
        provider.offered_directions,
        [Direction::ReceiveOnly, Direction::Transceive]
    );
    if retain_listener {
        assert!(provider.closed.is_empty());
    } else {
        assert_eq!(provider.closed, provider.offers[..1]);
    }
}

#[test]
fn dispatch_failure_retires_each_affected_generation_exactly_once() {
    let port = fresh().unwrap();
    let live = Observed {
        status_ready: true,
        active_revision: Some("active".into()),
        owners: [(port, 41)].into(),
    };
    let listener = BrowserPrincipal(fresh().unwrap());
    let scope = Scope {
        principal: &listener,
        port,
        listen: true,
        ptt: false,
    };
    let now = Instant::now();
    let access = Access {
        principal: &listener,
        active: &live,
        now,
    };
    for failure in [
        Dispatch::Offer,
        Dispatch::Candidate,
        Dispatch::Restart,
        Dispatch::Renew,
    ] {
        let fixture = Arc::new(Mutex::new(AsyncFixture {
            reject: Some(failure),
            ..Default::default()
        }));
        let mut signaling = Signaling::new(Box::new(FixtureTransport(fixture.clone())));
        let opened = signaling.open(
            access,
            scope,
            port,
            Direction::ReceiveOnly,
            material(b"v=0"),
        );
        let key = fixture.lock().unwrap().offers[0];
        let mut retired = vec![key];
        let result = opened.and_then(|key| {
            assert!(signaling.poll(&live, now));
            if failure == Dispatch::Candidate {
                return signaling.candidate(access, key, 0, Some(material(b"candidate:remote")));
            }
            let sdp = (failure == Dispatch::Restart).then(|| material(b"v=0"));
            signaling.update(access, scope, key, sdp).map(|_| ())
        });
        assert_eq!(result, Err(Fault::Unavailable));
        assert!(fixture.lock().unwrap().reject.is_none());
        if failure == Dispatch::Restart {
            retired.push(fixture.lock().unwrap().restarted[0].1);
        }
        assert!(matches!(
            signaling.state(access, *retired.last().unwrap()),
            Ok(State::Closed)
        ));
        assert!(signaling.poll(&live, now));
        assert!(!signaling.poll(&live, now));
        drop(signaling);
        assert_eq!(fixture.lock().unwrap().closed, retired);
    }
}

#[test]
fn restart_fences_late_receipts_and_revocation_closes_exactly_once() {
    let fixture = Arc::new(Mutex::new(AsyncFixture::default()));
    let mut signaling = Signaling::new(Box::new(FixtureTransport(fixture.clone())));
    let port = fresh().unwrap();
    let live = Observed {
        status_ready: true,
        active_revision: Some("active".into()),
        owners: [(port, 41)].into(),
    };
    let listener = BrowserPrincipal(fresh().unwrap());
    let scope = Scope {
        principal: &listener,
        port,
        listen: true,
        ptt: true,
    };
    let now = Instant::now();
    let access = Access {
        principal: &listener,
        active: &live,
        now,
    };
    let key = signaling
        .open(access, scope, port, Direction::Transceive, material(b"v=0"))
        .unwrap();
    let next = signaling
        .update(access, scope, key, Some(material(b"v=0")))
        .unwrap();
    assert_ne!(key, next);
    fixture
        .lock()
        .unwrap()
        .receipts
        .extend([Receipt::Closed(key), Receipt::Attached(next)]);
    assert!(signaling.poll(&live, now));
    assert!(matches!(
        signaling.book.state(access, next),
        Ok(State::Active(_))
    ));
    assert_eq!(
        signaling.update(access, scope, key, None),
        Err(Fault::Conflict)
    );
    fixture.lock().unwrap().candidate_full = true;
    let retry =
        |s: &mut Signaling| s.candidate(access, next, 0, Some(material(b"candidate:remote")));
    assert_eq!(retry(&mut signaling), Err(Fault::Unavailable));
    retry(&mut signaling).unwrap();
    assert_eq!(fixture.lock().unwrap().submissions, 2);
    assert!(matches!(
        signaling.state(access, next),
        Ok(State::Active(_))
    ));
    signaling.poll(&live, now);
    assert_eq!(signaling.update(access, scope, next, None), Ok(next));
    assert_eq!(
        signaling.update(
            access,
            Scope {
                ptt: false,
                ..scope
            },
            next,
            None
        ),
        Err(Fault::Forbidden)
    );
    signaling.poll(&live, now);
    assert!(matches!(
        signaling.book.state(access, next),
        Ok(State::Closed)
    ));
    drop(signaling);
    assert_eq!(fixture.lock().unwrap().closed, [next]);
}
