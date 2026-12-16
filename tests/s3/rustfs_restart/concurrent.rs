use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc,
    },
    time::Duration,
};

use futures::{future::join_all, stream, StreamExt};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use s3wal::{
    open_or_initialize, open_with_profile, AppendContention, AppendOptions, AppendOutcome, Limits,
    LogPosition, Profile, S3LogWriter,
};
use tokio::sync::{mpsc, Barrier};

use super::RustFs;

const PREFIX: &str = "contended";
const WRITERS: usize = 4;
const BURST: u8 = 12;

// Keep the first fragment response from each independent client until the
// server is killed. The test observes the winner even when no writer can.
#[derive(Clone, Debug)]
struct Race {
    writer: usize,
    sequence: Arc<AtomicU8>,
    responses: mpsc::UnboundedSender<(usize, u8, u16)>,
    release: Arc<Barrier>,
}

impl HttpConnector for Race {
    fn connect(&self, options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            inner: ReqwestConnector::default().connect(options)?,
            race: self.clone(),
        }))
    }
}

#[derive(Debug)]
struct Client {
    inner: HttpClient,
    race: Race,
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.method() != "PUT" || !request.uri().path().ends_with(".s3wal") {
            return self.inner.execute(request).await;
        }
        // Each writer has one outstanding append. All internal attempts at
        // the same operation carry the same sequence, even under contention.
        let sequence = self.race.sequence.load(Ordering::SeqCst);
        let response = self.inner.execute(request).await?;
        self.race
            .responses
            .send((self.race.writer, sequence, response.status().as_u16()))
            .unwrap();
        if sequence != 0 {
            return Ok(response);
        }
        self.race.release.wait().await;
        Err(HttpError::new(
            HttpErrorKind::Interrupted,
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        ))
    }
}

// Operation IDs contain the restart round, writer number and local sequence.
type Id = [u8; 3];

#[derive(Default)]
struct History {
    outcomes: HashMap<Id, AppendOutcome>,
    accepted: HashSet<Id>,
    replay: Vec<Id>,
}

impl History {
    async fn audit(&mut self, server: &RustFs) {
        let log = open_or_initialize(server.store(server.address), PREFIX, "audit")
            .await
            .unwrap();
        let reader = log.reader(Default::default()).await.unwrap();
        let first = LogPosition::from_offset(1);
        let mut positions = HashMap::new();
        let mut replay = Vec::new();
        let fragments = reader.scan(first, Limits::UNLIMITED).await.unwrap();
        let mut reads = stream::iter(&fragments)
            .map(|fragment| reader.read_records(fragment))
            .buffered(8);
        while let Some(read) = reads.next().await {
            for (position, bytes) in read.unwrap().1 {
                let id: Id = bytes.try_into().unwrap();
                assert_eq!(position, first + replay.len(), "gap at {id:?}");
                assert!(self.outcomes.contains_key(&id), "unknown record {id:?}");
                assert!(positions.insert(id, position).is_none(), "duplicate {id:?}");
                replay.push(id);
            }
        }
        assert!(
            replay.starts_with(&self.replay),
            "restart changed an earlier record"
        );
        assert_eq!(
            positions.keys().copied().collect::<HashSet<_>>(),
            self.accepted,
            "replay differs from the fragment PUTs accepted by RustFS"
        );
        for (id, result) in &self.outcomes {
            let actual = positions.get(id);
            match result {
                AppendOutcome::Committed(pos) => assert_eq!(actual, Some(pos), "{id:?}"),
                AppendOutcome::Contended(AppendContention::Durable) => {
                    assert!(actual.is_some(), "lost {id:?}")
                }
                AppendOutcome::Contended(AppendContention::Retryable) => {
                    assert!(actual.is_none(), "published {id:?}")
                }
                AppendOutcome::Contended(AppendContention::Indeterminate) => {}
            }
        }
        assert_eq!(
            reader.next_write_timestamp().await.unwrap(),
            first + replay.len()
        );
        self.replay = replay;
        log.close().await.unwrap();
    }
}

async fn round(server: &mut RustFs, history: &mut History, round: u8, offline: bool) {
    let (responses, mut received) = mpsc::unbounded_channel();
    let release = Arc::new(Barrier::new(WRITERS + 1));
    let mut logs = Vec::new();
    for writer in 0..WRITERS {
        let sequence = Arc::new(AtomicU8::new(0));
        let race = Race {
            writer,
            sequence: sequence.clone(),
            responses: responses.clone(),
            release: release.clone(),
        };
        let store = server
            .builder(server.address)
            .with_http_connector(race)
            .build()
            .unwrap();
        let log = open_with_profile(
            Arc::new(store),
            PREFIX,
            &format!("writer-{writer}"),
            Profile::MultiWriter,
        )
        .await
        .unwrap();
        logs.push((log, sequence));
    }
    let next = LogPosition::from_offset(1) + history.replay.len();
    let race = join_all(logs.iter().enumerate().map(|(i, (log, _))| async move {
        let options = AppendOptions::default().with_required_fragment_start(next);
        log.append_with_options_outcome(vec![round, i as u8, 0], Some(options))
            .await
            .unwrap()
    }));
    let restart = async {
        let mut winner = None;
        for _ in 0..WRITERS {
            let (writer, sequence, status) = received.recv().await.unwrap();
            assert_eq!(sequence, 0);
            match status {
                200 => assert!(winner.replace(writer).is_none(), "multiple winners"),
                409 | 412 => {}
                _ => panic!("unexpected fragment response {status}"),
            }
        }
        server.kill();
        if !offline {
            server.boot();
        }
        release.wait().await;
        winner.expect("no fragment stored")
    };
    let (results, winner) = tokio::join!(race, restart);
    if offline {
        server.boot();
    }
    for (i, outcome) in results.into_iter().enumerate() {
        let expected = if offline {
            AppendOutcome::Contended(AppendContention::Indeterminate)
        } else if i == winner {
            AppendOutcome::Committed(next)
        } else {
            AppendOutcome::Contended(AppendContention::Retryable)
        };
        assert_eq!(outcome, expected, "round {round}, writer {i}");
        history.outcomes.insert([round, i as u8, 0], outcome);
    }
    history.accepted.insert([round, winner as u8, 0]);
    let previous = history.replay.len();
    history.audit(server).await;
    assert_eq!(&history.replay[previous..], &[[round, winner as u8, 0]]);

    // Reuse every handle under ordinary contention. Never replay an ambiguous call.
    let bursts = join_all(
        logs.into_iter()
            .enumerate()
            .map(|(i, (log, sequence))| burst(log, sequence, round, i as u8)),
    )
    .await;
    for burst in bursts {
        history.outcomes.extend(burst);
    }
    while let Ok((writer, sequence, status)) = received.try_recv() {
        let id = [round, writer as u8, sequence];
        match status {
            200 => assert!(history.accepted.insert(id), "stored twice: {id:?}"),
            409 | 412 => {}
            _ => panic!("unexpected fragment response {status}"),
        }
    }
    history.audit(server).await;
    assert!(
        history.replay.len() > previous + 1,
        "no progress after restart"
    );
}

async fn burst(
    log: S3LogWriter,
    current: Arc<AtomicU8>,
    round: u8,
    writer: u8,
) -> Vec<(Id, AppendOutcome)> {
    let mut results = Vec::new();
    for sequence in 1..=BURST {
        current.store(sequence, Ordering::SeqCst);
        let id = [round, writer, sequence];
        let outcome = log
            .append_with_options_outcome(id.to_vec(), None)
            .await
            .unwrap();
        results.push((id, outcome));
    }
    log.close().await.unwrap();
    results
}

#[tokio::test]
#[ignore = "starts and kills a private RustFS server, requires rustfs and curl"]
async fn concurrent_writers_survive_repeated_restarts() {
    let mut server = RustFs::start();
    let mut history = History::default();
    for (index, offline) in [false, true, false, true].into_iter().enumerate() {
        tokio::time::timeout(
            Duration::from_secs(60),
            round(&mut server, &mut history, index as u8, offline),
        )
        .await
        .unwrap_or_else(|_| panic!("writers stalled in round {index}"));
    }
    server.kill();
    server.boot();
    let len = history.replay.len();
    history.audit(&server).await;
    assert_eq!(history.replay.len(), len);
    let confirmed = history
        .outcomes
        .values()
        .filter(|outcome| {
            matches!(
                outcome,
                AppendOutcome::Committed(_) | AppendOutcome::Contended(AppendContention::Durable)
            )
        })
        .count();
    eprintln!(
        "{} attempts, {confirmed} confirmed, {len} accepted and replayed",
        history.outcomes.len()
    );
}
