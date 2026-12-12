//! ClickHouse HTTP interface client built on `runnel_core::execution::HttpPort`.

use runnel_core::execution::{HttpMethod, HttpPort, HttpRequest, HttpTransportOptions, SecretPort};
use std::collections::BTreeMap;
use std::time::Duration;
use url::Url;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryResponse {
    pub status: u16,
    pub body: String,
}

pub struct ClickHouseClient {
    base_url: Url,
    database: String,
    user: String,
    password: String,
}

impl ClickHouseClient {
    pub fn from_secrets(
        base_url: &str,
        database: &str,
        user_secret: &str,
        password_secret: &str,
        secrets: &mut impl SecretPort,
    ) -> Result<Self, &'static str> {
        let parsed = Url::parse(base_url).map_err(|_| "invalid_url")?;
        let user = secrets
            .access(user_secret, Duration::from_secs(10))
            .map_err(|_| "secret_resolution_failed")?
            .value;
        let password = secrets
            .access(password_secret, Duration::from_secs(10))
            .map_err(|_| "secret_resolution_failed")?
            .value;
        Ok(Self {
            base_url: parsed,
            database: database.to_owned(),
            user,
            password,
        })
    }

    pub fn with_credentials(
        base_url: &str,
        database: &str,
        user: impl Into<String>,
        password: impl Into<String>,
    ) -> Result<Self, &'static str> {
        let parsed = Url::parse(base_url).map_err(|_| "invalid_url")?;
        Ok(Self {
            base_url: parsed,
            database: database.to_owned(),
            user: user.into(),
            password: password.into(),
        })
    }

    /// Execute a SQL statement with optional ClickHouse query parameters (`param_<k>`).
    pub fn execute_sql(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        sql: &str,
        params: &BTreeMap<String, String>,
        dedup_token: Option<&str>,
    ) -> Result<QueryResponse, &'static str> {
        self.execute_sql_as(http, sql, params, dedup_token, None)
    }

    /// Like [`execute_sql`](Self::execute_sql), naming the query with `query_id`. The server
    /// refuses a second query of the same id while the first still runs, and lists the running
    /// one in `system.processes`, which is how a retry finds a statement whose answer was lost.
    pub fn execute_sql_as(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        sql: &str,
        params: &BTreeMap<String, String>,
        dedup_token: Option<&str>,
        query_id: Option<&str>,
    ) -> Result<QueryResponse, &'static str> {
        let mut url = self.base_url.clone();
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("database", &self.database);
            for (k, v) in params {
                qp.append_pair(&format!("param_{k}"), v);
            }
            if let Some(token) = dedup_token {
                qp.append_pair("insert_deduplication_token", token);
            }
            if let Some(id) = query_id {
                qp.append_pair("query_id", id);
            }
        }
        let mut headers = BTreeMap::new();
        headers.insert("X-ClickHouse-User".to_owned(), self.user.clone());
        headers.insert("X-ClickHouse-Key".to_owned(), self.password.clone());
        headers.insert(
            "Content-Type".to_owned(),
            "text/plain; charset=utf-8".to_owned(),
        );

        let request = HttpRequest {
            url: url.to_string(),
            method: HttpMethod::Post,
            headers,
            body: Some(sql.as_bytes().to_vec()),
            json_rpc_id: None,
            transport: HttpTransportOptions::default(),
        };

        let resp = http
            .send(&request, MAX_RESPONSE_BYTES, Duration::from_secs(30))
            .map_err(|_| "http_transport_failed")?;
        let body = String::from_utf8_lossy(&resp.body).into_owned();
        if resp.status >= 400 {
            return Err("clickhouse_http_error");
        }
        Ok(QueryResponse {
            status: resp.status,
            body,
        })
    }

    /// Run a `SELECT ... FORMAT JSONEachRow` statement and decode one JSON object per line.
    pub fn query_json_rows(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        sql: &str,
        params: &BTreeMap<String, String>,
    ) -> Result<Vec<serde_json::Value>, &'static str> {
        self.execute_sql(http, sql, params, None)?
            .body
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).map_err(|_| "clickhouse_response_invalid"))
            .collect()
    }

    /// Stream `JSONEachRow` NDJSON payload into a ClickHouse table.
    pub fn insert_json_each_row(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        qualified_table: &str,
        ndjson_body: Vec<u8>,
        dedup_token: Option<&str>,
    ) -> Result<QueryResponse, &'static str> {
        let mut url = self.base_url.clone();
        {
            let mut qp = url.query_pairs_mut();
            qp.append_pair("database", &self.database);
            qp.append_pair(
                "query",
                &format!("INSERT INTO {qualified_table} FORMAT JSONEachRow"),
            );
            if let Some(token) = dedup_token {
                qp.append_pair("insert_deduplication_token", token);
            }
        }
        let mut headers = BTreeMap::new();
        headers.insert("X-ClickHouse-User".to_owned(), self.user.clone());
        headers.insert("X-ClickHouse-Key".to_owned(), self.password.clone());
        headers.insert(
            "Content-Type".to_owned(),
            "application/x-ndjson; charset=utf-8".to_owned(),
        );

        let request = HttpRequest {
            url: url.to_string(),
            method: HttpMethod::Post,
            headers,
            body: Some(ndjson_body),
            json_rpc_id: None,
            transport: HttpTransportOptions::default(),
        };

        let resp = http
            .send(&request, MAX_RESPONSE_BYTES, Duration::from_secs(30))
            .map_err(|_| "http_transport_failed")?;
        let body = String::from_utf8_lossy(&resp.body).into_owned();
        if resp.status >= 400 {
            return Err("clickhouse_http_error");
        }
        Ok(QueryResponse {
            status: resp.status,
            body,
        })
    }
}
