/*
Copyright 2024-2025 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
use std::sync::Arc;

use axum::{
    Extension,
    extract::Query,
    http::status,
    response::{IntoResponse, Json, Response},
};
use csv::Writer;
use runtime_api_types::v1::{WorkerInfo, WorkerListResponse};
use serde::Deserialize;

use super::Format;
use runtime::worker::{Worker, WorkerRegistry};

#[derive(Debug, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::IntoParams))]
pub struct WorkersQueryParams {
    /// The format of the response (e.g., `json` or `csv`).
    #[serde(default)]
    pub format: Format,
}

fn worker_details(worker: &Arc<dyn Worker>) -> WorkerInfo {
    WorkerInfo {
        name: worker.name().to_string(),
        description: worker.description().map(|d| d.to_string()),
        is_llm: matches!(
            worker.schedule_parameters(),
            Some(runtime::worker::WorkerScheduleParameters::Prompt { .. })
        ),
        status: None,
    }
}

/// List Workers
///
/// Lists workers that run SQL or send prompts to chat models and routes.
#[cfg_attr(feature = "openapi", utoipa::path(
    get,
    path = "/v1/workers",
    operation_id = "get_workers",
    tag = "Workers",
    params(WorkersQueryParams),
    responses(
        (status = 200, description = "List of workers in JSON format", content((
            WorkerListResponse = "application/json",
            example = json!({
                "object": "list",
                "data": [
                    {
                        "name": "daily-report",
                        "description": "Send a daily prompt to the chat model.",
                        "is_llm": true
                    },
                    {
                        "name": "refresh-sales",
                        "description": "Run a SQL query.",
                        "is_llm": false
                    }
                ]
            })
        ), (
            String = "text/csv",
            example = "
name,description,is_llm,status
daily-report,Send a daily prompt to the chat model.,true,
refresh-sales,Run a SQL query.,false,
"
        ))),
        (status = 500, description = "Internal server error occurred while processing workers", content((
            serde_json::Value = "application/json",
            example = json!({
                "error": "App not initialized"
            })
        )))
    )
))]
pub(crate) async fn get(
    Extension(workers): Extension<WorkerRegistry>,
    Query(params): Query<WorkersQueryParams>,
) -> Response {
    let result = &*workers
        .read()
        .await
        .values()
        .map(worker_details)
        .collect::<Vec<_>>();

    match params.format {
        Format::Json => (
            status::StatusCode::OK,
            Json(WorkerListResponse {
                object: "list".to_string(),
                data: result.to_vec(),
            }),
        )
            .into_response(),
        Format::Csv => match convert_details_to_csv(result) {
            Ok(csv) => (status::StatusCode::OK, csv).into_response(),
            Err(e) => {
                tracing::error!(target: "runtime::http::v1::workers", "Error converting to CSV: {e}");
                (status::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
            }
        },
    }
}

fn convert_details_to_csv(workers: &[WorkerInfo]) -> Result<String, Box<dyn std::error::Error>> {
    let mut w = Writer::from_writer(vec![]);
    w.write_record(["name", "description", "is_llm", "status"])?;
    for worker in workers {
        w.serialize((
            &worker.name,
            &worker.description,
            worker.is_llm,
            &worker.status,
        ))?;
    }
    w.flush()?;
    Ok(String::from_utf8(w.into_inner()?)?)
}

#[cfg(test)]
mod tests {
    use super::{WorkerInfo, convert_details_to_csv};

    #[test]
    fn csv_keeps_sql_and_prompt_workers_with_different_optional_fields() {
        let rows = [
            WorkerInfo {
                name: "daily".into(),
                description: Some("Daily report".into()),
                is_llm: true,
                status: None,
            },
            WorkerInfo {
                name: "sync".into(),
                description: None,
                is_llm: false,
                status: None,
            },
        ];
        assert_eq!(
            convert_details_to_csv(&rows).expect("worker CSV"),
            "name,description,is_llm,status\ndaily,Daily report,true,\nsync,,false,\n"
        );
    }
}
