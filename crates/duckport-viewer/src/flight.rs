//! Read-only Flight client: `duckport.query` tickets and the `duckport.ping` action.
//! Nothing here can write; the viewer never sends `execute` or `append`.

use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_flight::{Action, FlightClient, Ticket};
use futures::StreamExt;
use tonic::transport::{Channel, Endpoint};

/// Whole-call ceiling for one query, including streaming the result.
pub const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Flight {
    channel: Channel,
}

/// A query result, cut short when it reached the row or byte ceiling.
pub struct QueryResult {
    pub batches: Vec<RecordBatch>,
    pub truncated: bool,
}

impl QueryResult {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }
}

impl Flight {
    pub fn new(uri: &str) -> anyhow::Result<Self> {
        let channel = Endpoint::from_shared(uri.to_string())?
            .connect_timeout(Duration::from_secs(5))
            .connect_lazy();
        Ok(Self { channel })
    }

    /// Run one read-only statement. Stops reading (and drops the stream) once
    /// `max_rows` rows or `max_bytes` bytes have arrived.
    pub async fn query(
        &self,
        sql: &str,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<QueryResult, String> {
        let ticket = serde_json::json!({ "type": "duckport.query", "sql": sql });
        let ticket = Ticket::new(serde_json::to_vec(&ticket).map_err(|e| e.to_string())?);
        let mut client = FlightClient::new(self.channel.clone());
        let fut = async move {
            let mut stream = client.do_get(ticket).await.map_err(flight_err)?;
            let mut batches = Vec::new();
            let (mut rows, mut bytes, mut truncated) = (0usize, 0usize, false);
            while let Some(item) = stream.next().await {
                let batch = item.map_err(flight_err)?;
                rows += batch.num_rows();
                bytes += batch.get_array_memory_size();
                batches.push(batch);
                if rows > max_rows || bytes > max_bytes {
                    truncated = true;
                    break;
                }
            }
            Ok::<_, String>(QueryResult { batches, truncated })
        };
        match tokio::time::timeout(QUERY_TIMEOUT, fut).await {
            Ok(r) => r,
            Err(_) => Err(format!("查询超过 {} 秒，已放弃", QUERY_TIMEOUT.as_secs())),
        }
    }

    /// `duckport.ping`: returns the server's JSON reply (version and catalog).
    pub async fn ping(&self) -> Result<serde_json::Value, String> {
        let mut client = FlightClient::new(self.channel.clone());
        let fut = async move {
            let mut stream = client
                .do_action(Action::new("duckport.ping", "{}"))
                .await
                .map_err(flight_err)?;
            match stream.next().await {
                Some(Ok(body)) => serde_json::from_slice(&body).map_err(|e| e.to_string()),
                Some(Err(e)) => Err(flight_err(e)),
                None => Err("ping 没有返回内容".to_string()),
            }
        };
        tokio::time::timeout(Duration::from_secs(5), fut)
            .await
            .unwrap_or_else(|_| Err("ping 超时".to_string()))
    }
}

fn flight_err(e: arrow_flight::error::FlightError) -> String {
    match e {
        arrow_flight::error::FlightError::Tonic(status) => {
            if status.code() == tonic::Code::Unavailable {
                format!("连不上 duckport-server：{}", status.message())
            } else {
                status.message().to_string()
            }
        }
        other => other.to_string(),
    }
}
