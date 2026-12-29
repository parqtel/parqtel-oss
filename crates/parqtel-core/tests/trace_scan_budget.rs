use parqtel_core::models::storage::{BlockMetadata, SignalType, StorageModel};
use parqtel_core::models::traces::{Span, SpanStatus};
use parqtel_core::storage::write_block_file;
use parqtel_core::Scanner;

// One test process owns the global scanner limits and counters.
#[tokio::test]
async fn trace_search_stops_scanning_at_the_result_cap() -> Result<(), Box<dyn std::error::Error>> {
    Scanner::configure_limits(12, 1, 1)?;
    let dir = tempfile::tempdir()?;
    let mut blocks = Vec::new();
    for id in (1..=12u8).rev() {
        let timestamp = i64::from(id);
        let span = Span {
            trace_id: [id; 16],
            span_id: [id; 8],
            trace_state: String::new(),
            name: "request".into(),
            kind: 2,
            start_time_ns: timestamp,
            end_time_ns: timestamp + 1,
            attributes: Default::default(),
            events: Vec::new(),
            links: Vec::new(),
            status: SpanStatus {
                code: 0,
                message: String::new(),
            },
            parent_span_id: [0; 8],
            flags: 0,
        };
        let path = dir.path().join(format!("trace-{id}.parquet"));
        let batch = StorageModel::traces_to_chunk(&[span])?;
        write_block_file(&path, batch, "none", None, 1, None, None)?;
        blocks.push(BlockMetadata {
            path,
            start_timestamp_ns: timestamp,
            end_timestamp_ns: timestamp + 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: SignalType::Traces,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    }

    let empty = Scanner::scan_traces(blocks.clone(), 0, 20, 0).await?;
    assert!(empty.is_empty());
    assert_eq!(Scanner::scan_metrics_snapshot().blocks, 0);

    let first = Scanner::scan_traces(blocks.clone(), 0, 20, 1).await?;
    assert!(matches!(first.as_slice(), [span] if span.trace_id == [12; 16]));
    assert_eq!(Scanner::scan_metrics_snapshot().blocks, 1);

    let last = Scanner::scan_traces_filtered(blocks, 0, 20, 1, Some([1; 16])).await?;
    assert!(matches!(last.as_slice(), [span] if span.trace_id == [1; 16]));
    assert_eq!(Scanner::scan_metrics_snapshot().blocks, 13);
    Ok(())
}
