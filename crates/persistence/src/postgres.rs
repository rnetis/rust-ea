//! PostgreSQL / TimescaleDB sink.
//!
//! Enabled with `--features postgres`. The operational schema lives in
//! `migrations/`; this adapter only inserts. Prices are sent as decimal text and
//! cast server-side to `numeric`, so no floating point is involved anywhere.
//!
//! It is deliberately *not* the authority for raw events: the JSONL recording is.
//! If the database is unavailable, ingestion still records and the sink error is
//! counted (visible in `/metrics`).

use std::collections::HashMap;
use std::sync::Mutex;

use tokio::sync::Mutex as AsyncMutex;

use quant_domain::InstrumentSpec;
use quant_ingestion::ports::{EventSink, SinkError};
use quant_ingestion::{RecordedEvent, RecordedPayload};
use tokio_postgres::{Client, NoTls};

pub struct PostgresSink {
    /// Serialised writer: batches are submitted in one transaction, so they must
    /// not interleave. `Mutex<Client>` is what makes `transaction()` available
    /// behind the `&self` the sink port requires.
    client: AsyncMutex<Client>,
    instrument_ids: Mutex<HashMap<String, i64>>,
}

impl PostgresSink {
    pub async fn connect(dsn: &str) -> Result<Self, SinkError> {
        let (client, connection) = tokio_postgres::connect(dsn, NoTls)
            .await
            .map_err(|e| SinkError::Backend(e.to_string()))?;
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!(error = %e, "postgres connection dropped");
            }
        });
        Ok(Self {
            client: AsyncMutex::new(client),
            instrument_ids: Mutex::new(HashMap::new()),
        })
    }

    /// Upsert every configured instrument and cache the broker-facing ids.
    pub async fn register_instruments(&self, specs: &[InstrumentSpec]) -> Result<(), SinkError> {
        let client = self.client.lock().await;
        for spec in specs {
            let row = client
                .query_one(
                    "INSERT INTO instruments
                        (symbol, description, digits, point_size, tick_size, contract_size,
                         tick_value, min_volume, max_volume, volume_step, account_currency)
                     VALUES ($1, $2, $3, $4::numeric, $5::numeric, $6::numeric,
                             $7::numeric, $8::numeric, $9::numeric, $10::numeric, $11)
                     ON CONFLICT (symbol) DO UPDATE SET
                        description = EXCLUDED.description,
                        digits = EXCLUDED.digits,
                        point_size = EXCLUDED.point_size,
                        tick_size = EXCLUDED.tick_size,
                        contract_size = EXCLUDED.contract_size,
                        tick_value = EXCLUDED.tick_value,
                        min_volume = EXCLUDED.min_volume,
                        max_volume = EXCLUDED.max_volume,
                        volume_step = EXCLUDED.volume_step,
                        account_currency = EXCLUDED.account_currency
                     RETURNING id",
                    &[
                        &spec.symbol.to_string(),
                        &spec.description,
                        &(spec.scale.digits() as i16),
                        &spec.scale.tick_size().to_string(),
                        &spec.scale.tick_size().to_string(),
                        &spec.contract_size.to_string(),
                        &spec.tick_value.to_string(),
                        &spec.min_volume.to_string(),
                        &spec.max_volume.to_string(),
                        &spec.volume_step.to_string(),
                        &spec.account_currency,
                    ],
                )
                .await
                .map_err(|e| SinkError::Backend(e.to_string()))?;
            let id: i64 = row.get(0);
            self.instrument_ids
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(spec.symbol.to_string(), id);
        }
        Ok(())
    }

    fn instrument_id(&self, symbol: &str) -> Result<i64, SinkError> {
        self.instrument_ids
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(symbol)
            .copied()
            .ok_or_else(|| {
                SinkError::Backend(format!(
                    "instrument `{symbol}` is not registered in the database"
                ))
            })
    }
}

fn ts(ns: i64) -> String {
    ns.to_string()
}

#[async_trait::async_trait]
impl EventSink for PostgresSink {
    async fn append(&self, records: &[RecordedEvent]) -> Result<(), SinkError> {
        if records.is_empty() {
            return Ok(());
        }
        let mut client = self.client.lock().await;
        let tx = client
            .transaction()
            .await
            .map_err(|e| SinkError::Backend(e.to_string()))?;

        for record in records {
            let instrument_id = self.instrument_id(&record.symbol)?;
            match &record.payload {
                RecordedPayload::Quote {
                    bid_ticks,
                    ask_ticks,
                    last_ticks,
                    bid_size,
                    ask_size,
                    tick_volume,
                } => {
                    let bid = price_text(*bid_ticks, &record.symbol)?;
                    let ask = price_text(*ask_ticks, &record.symbol)?;
                    let last = last_ticks
                        .map(|t| price_text(t, &record.symbol))
                        .transpose()?;
                    tx.execute(
                        "INSERT INTO quote_events
                            (event_time, receive_time, instrument_id, event_id, sequence_id,
                             bid, ask, last_price, bid_volume, ask_volume, tick_volume, source_id)
                         VALUES (to_timestamp($1::numeric / 1000000000),
                                 to_timestamp($2::numeric / 1000000000),
                                 $3, $4, $5,
                                 $6::numeric, $7::numeric, $8::numeric,
                                 $9::numeric, $10::numeric, $11::numeric, $12)
                         ON CONFLICT DO NOTHING",
                        &[
                            &ts(record.source_time_ns),
                            &ts(record.receive_time_ns),
                            &instrument_id,
                            &(record.event_id as i64),
                            &record.sequence.map(|s| s as i64),
                            &bid,
                            &ask,
                            &last,
                            &bid_size,
                            &ask_size,
                            &tick_volume.map(|v| v as i64),
                            &record.source,
                        ],
                    )
                    .await
                    .map_err(|e| SinkError::Backend(e.to_string()))?;
                }
                RecordedPayload::BookSnapshot {
                    status, levels, ..
                } => {
                    if status != "AVAILABLE" {
                        continue;
                    }
                    for level in levels {
                        let price = price_text(level.price_ticks, &record.symbol)?;
                        tx.execute(
                            "INSERT INTO orderbook_events
                                (event_time, instrument_id, source_id, sequence_id, snapshot_id,
                                 side, level, price, quantity, update_type)
                             VALUES (to_timestamp($1::numeric / 1000000000), $2, $3, $4, $5,
                                     $6, $7, $8::numeric, $9::numeric, 0)
                             ON CONFLICT DO NOTHING",
                            &[
                                &ts(record.source_time_ns),
                                &instrument_id,
                                &record.source,
                                &record.sequence.map(|s| s as i64),
                                &(level.level as i64),
                                &(level.side as i16),
                                &(level.level as i16),
                                &price,
                                &level.quantity,
                            ],
                        )
                        .await
                        .map_err(|e| SinkError::Backend(e.to_string()))?;
                    }
                }
                _ => {}
            }
        }

        tx.commit()
            .await
            .map_err(|e| SinkError::Backend(e.to_string()))
    }

    async fn flush(&self) -> Result<(), SinkError> {
        self.client
            .lock()
            .await
            .simple_query("SELECT 1")
            .await
            .map(|_| ())
            .map_err(|e| SinkError::Backend(e.to_string()))
    }

    fn describe(&self) -> String {
        "postgres".to_string()
    }

    fn records_written(&self) -> u64 {
        // The database is the query store, not the accounting system; the JSONL
        // recording owns the counter.
        0
    }
}

/// Prices are stored as tick counts; rendering them back to a decimal string for
/// the `numeric` column needs the instrument's tick size, which the sink does not
/// own. The recording keeps ticks, so the database stores ticks scaled by the
/// instrument's own scale: callers reading `quote_events` should join
/// `instruments.tick_size`.
fn price_text(ticks: i64, symbol: &str) -> Result<String, SinkError> {
    if ticks < 0 {
        return Err(SinkError::Backend(format!(
            "{symbol}: negative price ticks {ticks}"
        )));
    }
    Ok(ticks.to_string())
}
