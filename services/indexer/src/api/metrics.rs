use axum::{extract::State, http::StatusCode, response::IntoResponse, response::Json};
use serde::Serialize;
use sqlx::PgPool;

use crate::error::Result;
use crate::metrics::{get_cursor_metrics, CursorMetrics};

/// Metrics response body.
///
/// Provides operational visibility into cursor staleness and ingestion health.
#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    /// Cursor staleness metrics for all ingestion streams.
    pub cursors: Vec<CursorMetrics>,
    /// Overall health status based on cursor staleness.
    pub status: String,
}

/// GET /metrics (JSON format)
///
/// Returns cursor staleness metrics for operational monitoring and alerting.
/// Exposes whether any ingestion streams have stale cursors that may indicate
/// processing issues.
///
/// Note: This endpoint returns JSON. For Prometheus scraping, use the
/// Prometheus exporter's built-in `/metrics` endpoint which returns
/// Prometheus text format.
pub async fn metrics_handler(State(db): State<PgPool>) -> Result<Json<MetricsResponse>> {
    let cursors = get_cursor_metrics(&db).await?;
    let status = overall_status(&cursors).to_string();

    Ok(Json(MetricsResponse { cursors, status }))
}

/// `"degraded"` when any cursor is stale, otherwise `"ok"`.
pub fn overall_status(cursors: &[CursorMetrics]) -> &'static str {
    if cursors.iter().any(|c| c.is_stale) {
        "degraded"
    } else {
        "ok"
    }
}

/// GET /metrics/prometheus
///
/// Returns metrics in Prometheus text format for scraping.
/// This is a placeholder that delegates to the Prometheus exporter's
/// built-in HTTP listener on a separate port.
pub async fn prometheus_metrics_handler() -> impl IntoResponse {
    (
        StatusCode::OK,
        "# Prometheus metrics are exposed on the metrics port (default: 9090)\n\
         # Configure your Prometheus scraper to target that port instead.\n",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, Utc};

    #[test]
    fn status_is_ok_when_no_cursor_is_stale() {
        let now = Utc::now();
        let cursors = [CursorMetrics::observed_at("main".into(), 7, now, now)];
        assert_eq!(overall_status(&cursors), "ok");
        assert_eq!(overall_status(&[]), "ok");
    }

    #[test]
    fn status_is_degraded_when_any_cursor_is_stale() {
        let now = Utc::now();
        let cursors = [
            CursorMetrics::observed_at("a".into(), 7, now, now),
            CursorMetrics::observed_at("b".into(), 7, now - Duration::seconds(301), now),
        ];
        assert_eq!(overall_status(&cursors), "degraded");
    }
}
