use super::*;
use std::time::Duration;

fn material(bytes: &[u8]) -> SecretBytes {
    SecretBytes::new(bytes.to_vec())
}

fn book_candidate(
    book: &mut Book,
    access: Access<'_>,
    key: WorkKey,
    sequence: usize,
    contents: Option<SecretBytes>,
) -> Result<Option<CandidateWork>, Fault> {
    let mut submitted = None;
    book.candidate(access, key, sequence, contents, |work| {
        submitted = Some(work);
        Ok(true)
    })?;
    Ok(submitted)
}

fn check_browser_candidate_capacity(
    book: &mut Book,
    access: Access<'_>,
    key: WorkKey,
    approval: Approval,
) {
    let candidate = |sequence: usize| {
        let port = 50_000 + sequence;
        material(format!("candidate:1 1 UDP 2130706431 127.0.0.1 {port} typ host").as_bytes())
    };
    for sequence in 0..MAX_CANDIDATES {
        let work = book_candidate(book, access, key, sequence, Some(candidate(sequence)))
            .unwrap()
            .unwrap();
        assert_eq!(work.key.sequence, sequence);
        book.acknowledge_candidate(work.key, access.active, access.now)
            .unwrap();
    }

    // The terminal marker needs a new slot. Replaying the last accepted entry does not.
    assert!(matches!(
        book_candidate(book, access, key, MAX_CANDIDATES, None),
        Err(Fault::TooLarge)
    ));
    let last = MAX_CANDIDATES - 1;
    assert!(
        book_candidate(book, access, key, last, Some(candidate(last)))
            .unwrap()
            .is_none()
    );

    // The station still publishes its own host candidate and terminal marker.
    let local = b"candidate:1 1 UDP 2130706431 127.0.0.1 51000 typ host";
    book.local_candidate(key, access.active, access.now, 0, Some(material(local)))
        .unwrap();
    book.local_candidate(key, access.active, access.now, 1, None)
        .unwrap();
    assert!(
        matches!(book.local_candidates(access, key).unwrap(), [Some(value), None] if value.expose_bytes() == local)
    );

    let next = book
        .restart(access, key, approval, material(b"new offer"))
        .unwrap()
        .key;
    assert_eq!(next.session, key.session);
    assert_eq!(next.ice_generation, key.ice_generation + 1);
    assert!(book.local_candidates(access, next).unwrap().is_empty());
    for sequence in 0..MAX_CANDIDATES {
        book.local_candidate(
            next,
            access.active,
            access.now,
            sequence,
            Some(candidate(sequence)),
        )
        .unwrap();
    }
    assert_eq!(
        book.local_candidate(next, access.active, access.now, MAX_CANDIDATES, None),
        Err(Fault::TooLarge)
    );
    book.local_candidate(next, access.active, access.now, last, Some(candidate(last)))
        .unwrap();
    assert_eq!(
        book.local_candidates(access, next).unwrap().len(),
        MAX_CANDIDATES
    );
    let end = book_candidate(book, access, next, 0, None)
        .unwrap()
        .unwrap();
    book.acknowledge_candidate(end.key, access.active, access.now)
        .unwrap();
}

#[test]
fn webrtc_session_work_binds_browser_port_runtime_and_ice_generation() {
    let [principal, other] = [
        BrowserPrincipal(fresh().unwrap()),
        BrowserPrincipal(fresh().unwrap()),
    ];
    let port = fresh().unwrap();
    let now = Instant::now();
    let until = now + Duration::from_secs(1);
    let active = Observed {
        status_ready: true,
        active_revision: Some("revision-1".into()),
        owners: [(port, 42)].into(),
    };
    let first = Access {
        principal: &principal,
        active: &active,
        now,
    };
    let second = Access {
        principal: &other,
        ..first
    };
    let receive = Approval {
        direction: Direction::ReceiveOnly,
        until,
    };
    let mut book = Book::default();
    assert_eq!(
        book.offer(
            first,
            port,
            Direction::Transceive,
            receive,
            material(b"offer")
        )
        .err(),
        Some(Fault::Forbidden)
    );
    assert!(matches!(
        book.offer(
            first,
            port,
            Direction::ReceiveOnly,
            Approval {
                until: now,
                ..receive
            },
            material(b"offer")
        ),
        Err(Fault::Forbidden)
    ));
    let offer_receive = |book: &mut Book| {
        book.offer(
            first,
            port,
            Direction::ReceiveOnly,
            receive,
            material(b"offer"),
        )
        .unwrap()
    };
    let mut gathering = Book::default();
    let gathered = offer_receive(&mut gathering).key;
    check_browser_candidate_capacity(&mut gathering, first, gathered, receive);

    // A reload can close the station gate while retaining the same port, revision and owner.
    let interrupted = offer_receive(&mut book).key;
    let collision = with_next_test_id(interrupted.session, || {
        book.offer(
            second,
            port,
            Direction::ReceiveOnly,
            receive,
            material(b"offer"),
        )
    });
    assert!(matches!(collision, Err(Fault::Unavailable)));
    assert!(matches!(
        book.state(first, interrupted),
        Ok(State::Pending(None))
    ));
    let paused = Observed {
        status_ready: false,
        ..active.clone()
    };
    assert!(matches!(
        book.offer(
            Access {
                active: &paused,
                ..first
            },
            port,
            Direction::ReceiveOnly,
            receive,
            material(b"offer")
        ),
        Err(Fault::Unavailable)
    ));
    let mut withdrawals = Vec::new();
    book.sweep(&paused, now, |key| withdrawals.push(key));
    // Answers and local trickle receipts may already be in flight when control resumes.
    assert_eq!(
        book.answer_ready(interrupted, &active, now, material(b"v=0\r\n")),
        Err(Fault::Gone)
    );
    assert_eq!(
        book.local_candidate(interrupted, &active, now, 0, None),
        Err(Fault::Gone)
    );
    book.sweep(&active, now, |key| withdrawals.push(key));
    assert_eq!(withdrawals, [interrupted]);
    let state = book.state(first, interrupted).unwrap();
    assert!(matches!(state, State::Closed));

    let offer = offer_receive(&mut book);
    let key = offer.key;
    assert_ne!(key.session, interrupted.session);
    assert_eq!(offer.direction, Direction::ReceiveOnly);
    assert_eq!(offer.sdp.expose_bytes(), b"offer");
    assert!(matches!(book.state(first, key), Ok(State::Pending(None))));
    assert!(matches!(book.state(second, key), Err(Fault::Forbidden)));
    assert!(matches!(
        book.state(
            first,
            WorkKey {
                port: fresh().unwrap(),
                ..key
            }
        ),
        Err(Fault::Forbidden)
    ));

    assert_eq!(
        book_candidate(
            &mut book,
            first,
            key,
            0,
            Some(SecretBytes::new(vec![0; MAX_CANDIDATE_BYTES + 1]))
        )
        .err(),
        Some(Fault::TooLarge)
    );
    let wrong_port = WorkKey {
        port: fresh().unwrap(),
        ..key
    };
    assert_eq!(
        book.answer_ready(wrong_port, &active, now, material(b"answer")),
        Err(Fault::Forbidden)
    );
    assert!(matches!(book.state(first, key), Ok(State::Pending(None))));
    let candidate = book_candidate(&mut book, first, key, 0, Some(material(b"candidate-a")))
        .unwrap()
        .unwrap();
    assert_eq!(
        candidate.contents.as_ref().unwrap().expose_bytes(),
        b"candidate-a"
    );
    assert!(
        book_candidate(&mut book, first, key, 0, Some(material(b"candidate-a")))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        book_candidate(&mut book, first, key, 0, Some(material(b"different"))).err(),
        Some(Fault::Conflict)
    );
    assert_eq!(
        book_candidate(&mut book, first, key, 2, None).err(),
        Some(Fault::Conflict)
    );
    let end = book_candidate(&mut book, first, key, 1, None)
        .unwrap()
        .unwrap();
    assert!(end.contents.is_none());
    assert_eq!(
        book_candidate(&mut book, first, key, 2, None).err(),
        Some(Fault::Conflict)
    );
    assert_eq!(
        book.acknowledge_candidate(end.key, &active, now),
        Err(Fault::Conflict)
    );
    book.acknowledge_candidate(candidate.key, &active, now)
        .unwrap();
    book.acknowledge_candidate(candidate.key, &active, now)
        .unwrap();
    book.acknowledge_candidate(end.key, &active, now).unwrap();

    assert_eq!(book.activate(key, &active, now), Err(Fault::Conflict));
    assert_eq!(
        book.acknowledge_candidate(
            CandidateKey {
                offer: key,
                sequence: 2
            },
            &active,
            now
        ),
        Err(Fault::Conflict)
    );
    assert_eq!(
        book.local_candidate(key, &active, now, 1, None),
        Err(Fault::Conflict)
    );
    assert!(book.local_candidates(first, key).unwrap().is_empty());
    // Replaying the station's complete trickle list publishes each entry once.
    let local = b"candidate:1 1 UDP 2130706431 127.0.0.1 50000 typ host";
    for _ in 0..2 {
        book.local_candidate(key, &active, now, 0, Some(material(local)))
            .unwrap();
        book.local_candidate(key, &active, now, 1, None).unwrap();
        book.answer_ready(key, &active, now, material(b"answer"))
            .unwrap();
    }
    assert_eq!(
        book.local_candidate(key, &active, now, 2, Some(material(local))),
        Err(Fault::Conflict)
    );
    assert_eq!(
        book.answer_ready(key, &active, now, material(b"different answer")),
        Err(Fault::Conflict)
    );
    assert!(matches!(
        book.local_candidates(first, key).unwrap(),
        [Some(candidate), None] if candidate.expose_bytes() == local
    ));
    assert!(matches!(
        book.state(first, key),
        Ok(State::Pending(Some(sdp))) if sdp.expose_bytes() == b"answer"
    ));
    book.activate(key, &active, now).unwrap();
    book.answer_ready(key, &active, now, material(b"answer"))
        .unwrap();
    assert_eq!(
        book.answer_ready(key, &active, now, material(b"different answer")),
        Err(Fault::Conflict)
    );
    book.activate(key, &active, now).unwrap();
    assert!(
        matches!(book.state(first, key), Ok(State::Active(sdp)) if sdp.expose_bytes() == b"answer")
    );
    assert_eq!(
        book.restart(second, key, receive, material(b"another offer"))
            .err(),
        Some(Fault::Forbidden)
    );
    assert_eq!(
        book.restart(first, key, receive, material(b"")).err(),
        Some(Fault::Invalid)
    );
    assert!(matches!(book.state(first, key), Ok(State::Active(_))));
    let renewed = book
        .restart(first, key, receive, material(b"another offer"))
        .unwrap();
    assert_eq!(renewed.key.session, key.session);
    assert!(renewed.key.ice_generation > key.ice_generation);
    assert!(
        book.local_candidates(first, renewed.key)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        book.current_key(first, port, key.session)
            .unwrap()
            .ice_generation,
        renewed.key.ice_generation
    );
    assert!(matches!(
        book.state(first, renewed.key),
        Ok(State::Pending(None))
    ));
    assert_eq!(book.activate(key, &active, now), Err(Fault::Conflict));
    assert_eq!(
        book.acknowledge_candidate(candidate.key, &active, now),
        Err(Fault::Conflict)
    );
    assert_eq!(book.revoke(key), Err(Fault::Conflict));

    let later = now + Duration::from_millis(1);
    let extended = Approval {
        until: until + Duration::from_secs(1),
        ..receive
    };
    book.renew(
        Access {
            now: later,
            ..first
        },
        renewed.key,
        extended,
    )
    .unwrap();
    assert!(matches!(
        book.state(
            Access {
                now: until,
                ..first
            },
            renewed.key
        ),
        Ok(State::Pending(None))
    ));
    book.close(first, renewed.key).unwrap();
    book.close(first, renewed.key).unwrap();
    assert!(matches!(book.state(first, renewed.key), Ok(State::Closed)));
    assert_eq!(book.activate(renewed.key, &active, now), Err(Fault::Gone));

    let transceive = Approval {
        direction: Direction::Transceive,
        until,
    };
    let tx = book
        .offer(
            first,
            port,
            Direction::Transceive,
            transceive,
            material(b"offer"),
        )
        .unwrap();
    assert_eq!(book.renew(first, tx.key, receive), Err(Fault::Forbidden));
    assert!(matches!(book.state(first, tx.key), Ok(State::Closed)));
    let revoked = offer_receive(&mut book);
    book.revoke(revoked.key).unwrap();
    assert!(matches!(book.state(first, revoked.key), Ok(State::Closed)));

    let expired = offer_receive(&mut book);
    assert_eq!(book.activate(expired.key, &active, until), Err(Fault::Gone));
    let stale = offer_receive(&mut book);
    let new_owner = Observed {
        owners: [(port, 43)].into(),
        ..active.clone()
    };
    assert_eq!(book.activate(stale.key, &new_owner, now), Err(Fault::Gone));
    let old_revision = offer_receive(&mut book);
    let new_revision = Observed {
        active_revision: Some("revision-2".into()),
        ..active.clone()
    };
    let mut retired = Vec::new();
    book.sweep(&new_revision, now, |key| retired.push(key));
    assert!(retired.contains(&old_revision.key));
    assert!(matches!(
        book.state(first, old_revision.key),
        Ok(State::Closed)
    ));
    let old = retired.len();
    book.sweep(&active, extended.until, |key| retired.push(key));
    assert_eq!(retired.len(), old);
    assert!(book.0.is_empty());
}
