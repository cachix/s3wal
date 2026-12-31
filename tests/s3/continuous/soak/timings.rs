//! Summarize after drain so sorting and printing stay outside the writer window.
use super::*;
use crate::requests::OperationTimes;

// Intersect the sorted requests with the longest admission wait. A group
// of concurrent reads can occupy the same wall-clock interval only once.
fn overlap(
    samples: &[(Instant, Duration, Option<tokio::task::Id>)],
    start: Instant,
    end: Instant,
    only: Option<tokio::task::Id>,
) -> Duration {
    let mut through = start;
    let mut covered = Duration::ZERO;
    for &(at, elapsed, task) in samples {
        if only.is_some() && task != only {
            continue;
        }
        let until = end.min(at + elapsed);
        covered += until.saturating_duration_since(through.max(at));
        through = through.max(until);
    }
    covered
}

fn percentile(sorted: &[u64], p: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[(sorted.len() * p).div_ceil(100) - 1]
}

pub(super) fn report(
    rows: BTreeMap<&str, OperationTimes>,
    admission: &profile::Admission,
    http: u64,
    total_us: u64,
    slowest_us: u64,
) {
    let mut attempts = 0;
    let mut total = 0;
    let mut slowest = 0;
    for (name, mut row) in rows {
        row.samples.sort_unstable_by_key(|s| s.0);
        let during_wait = |own: bool| {
            admission.longest.map_or(0, |(duration, end, writer)| {
                overlap(&row.samples, end - duration, end, own.then_some(writer)).as_micros()
            })
        };
        let mut times: Vec<_> = row.samples.iter().map(|s| s.1.as_micros() as u64).collect();
        times.sort_unstable();
        let sum = times.iter().sum::<u64>();
        let max = times.last().copied().unwrap_or_default();
        attempts += row.attempts;
        total += sum;
        slowest = slowest.max(max);
        eprintln!(
            "soak_operation name={name} attempts={} cancelled={} conflicts={} errors={} \
             total_us={sum} p50_us={} p95_us={} p99_us={} max_us={max} wait_us={} own_us={}",
            row.attempts,
            row.attempts - times.len() as u64,
            row.conflicts,
            row.errors,
            percentile(&times, 50),
            percentile(&times, 95),
            percentile(&times, 99),
            during_wait(false),
            during_wait(true),
        );
    }
    assert_eq!((attempts, total, slowest), (http, total_us, slowest_us));
}

#[test]
fn timing_percentiles_use_completed_attempts() {
    assert_eq!(percentile(&[], 95), 0);
    let times = (1..=20).collect::<Vec<_>>();
    assert_eq!(percentile(&times, 50), 10);
    assert_eq!(percentile(&times, 95), 19);
    assert_eq!(percentile(&times, 99), 20);
}

#[tokio::test]
async fn concurrent_requests_cover_each_instant_only_once() {
    let at = Instant::now();
    let ms = Duration::from_millis;
    let writer = tokio::spawn(async { tokio::task::id() }).await.unwrap();
    let calls = [
        (at, ms(5), Some(writer)),
        (at + ms(3), ms(3), None),
        (at + ms(4), ms(1), Some(writer)),
        (at + ms(8), ms(5), Some(writer)),
    ];
    let start = at + ms(2);
    let end = at + ms(10);
    assert_eq!(overlap(&calls, start, end, None), ms(6));
    assert_eq!(overlap(&calls, start, end, Some(writer)), ms(5));
}

#[test]
fn identify_ticket_requests_and_conditional_page_writes() {
    use crate::requests::writer_operation;
    use object_store::client::HttpRequest;

    let mut request = HttpRequest::new(String::from("<Key>log/admission/123</Key>").into());
    *request.uri_mut() = "/bucket?list-type=2&prefix=log%2Fadmission%2F"
        .parse()
        .unwrap();
    assert_eq!(writer_operation(&request, 1), "ticket_list");
    *request.uri_mut() = "/bucket?list-type=2&prefix=log%2Fother%2F".parse().unwrap();
    assert_eq!(writer_operation(&request, 1), "other_list");
    *request.method_mut() = "POST".parse().unwrap();
    *request.uri_mut() = "/bucket?delete".parse().unwrap();
    assert_eq!(writer_operation(&request, 2), "ticket_delete_objects");
    *request.method_mut() = "DELETE".parse().unwrap();
    *request.uri_mut() = "/log/admission/123".parse().unwrap();
    assert_eq!(writer_operation(&request, 2), "ticket_delete");
    *request.method_mut() = "PUT".parse().unwrap();
    assert_eq!(writer_operation(&request, 3), "ticket_put");
    *request.uri_mut() = "/log/idempotency/claims/123".parse().unwrap();
    assert_eq!(writer_operation(&request, 3), "page_update");
    request
        .headers_mut()
        .insert("if-none-match", "*".parse().unwrap());
    assert_eq!(writer_operation(&request, 3), "page_create");
    *request.uri_mut() = "/log/idempotency/groups/123".parse().unwrap();
    assert_eq!(writer_operation(&request, 3), "group_put");
    *request.method_mut() = "GET".parse().unwrap();
    assert_eq!(writer_operation(&request, 0), "group_get");
    *request.method_mut() = "HEAD".parse().unwrap();
    *request.uri_mut() = "/log/manifest/MANIFEST".parse().unwrap();
    assert_eq!(writer_operation(&request, 3), "manifest_head");
}
