//! The reranker's client (docs/INDEX-V2.md, "Reranker"): scores
//! `(query, candidate)` pairs over HTTP using vLLM's `/score`, standard
//! `/v1/rerank` (`llama-server --reranking`, Jina, Voyage, Cohere), or
//! DeepInfra's `/v1/inference/<model>`, with optional Bearer authentication
//! (`api_key_env`), sigmoid logit activation, and an optional Stage 2 cascade
//! reranker (`[reranker.stage2]`).
//!
//! Candidate texts are built here: an entity's card (path, title, summary or
//! seed, the names it defines), and the chunk of its file the query best
//! matches (a symbol's or section's own chunk), clipped to `doc_chars`.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};

use super::Pg;
use crate::config::{Reranker, RerankerStage2};

struct EndpointClient {
    agent: ureq::Agent,
    endpoint: String,
    model: String,
    protocol: String,
    api_key_env: String,
    activation: String,
    instruction: String,
    max_tokens_per_doc: usize,
}

impl EndpointClient {
    fn from_stage1(cfg: &Reranker) -> Self {
        Self {
            agent: build_agent(cfg.timeout_ms),
            endpoint: cfg.endpoint.trim_end_matches('/').to_string(),
            model: cfg.model.clone(),
            protocol: normalize_protocol(&cfg.protocol),
            api_key_env: cfg.api_key_env.clone(),
            activation: normalize_activation(&cfg.activation),
            instruction: cfg.instruction.clone(),
            max_tokens_per_doc: cfg.max_tokens_per_doc,
        }
    }

    fn from_stage2(s1: &Reranker, s2: &RerankerStage2) -> Self {
        Self {
            agent: build_agent(s2.timeout_ms),
            endpoint: s2.endpoint.trim_end_matches('/').to_string(),
            model: s2.model.clone(),
            protocol: normalize_protocol(&s2.protocol),
            api_key_env: s2.api_key_env.clone(),
            activation: normalize_activation(&s2.activation),
            instruction: if s2.instruction.is_empty() {
                s1.instruction.clone()
            } else {
                s2.instruction.clone()
            },
            max_tokens_per_doc: if s2.max_tokens_per_doc == 0 {
                s1.max_tokens_per_doc
            } else {
                s2.max_tokens_per_doc
            },
        }
    }

    fn score(&self, query: &str, docs: &[String]) -> Result<Vec<f64>> {
        self.score_with_key(
            query,
            docs,
            crate::config::resolve_api_key(&self.api_key_env)?.as_deref(),
        )
    }

    fn score_with_key(
        &self,
        query: &str,
        docs: &[String],
        bearer: Option<&str>,
    ) -> Result<Vec<f64>> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let (url, body) = match self.protocol.as_str() {
            "rerank" => {
                let mut body = json!({
                    "query": query,
                    "documents": docs,
                });
                if !self.model.is_empty() {
                    body["model"] = json!(self.model);
                }
                (rerank_url(&self.endpoint), body)
            }
            "deepinfra" => (
                deepinfra_url(&self.endpoint, &self.model),
                json!({
                    "queries": [query],
                    "documents": docs,
                }),
            ),
            _ => {
                let mut body = json!({
                    "model": self.model,
                    "queries": query,
                    "documents": docs,
                    "instruction": self.instruction,
                });
                if self.max_tokens_per_doc > 0 {
                    body["max_tokens_per_doc"] = json!(self.max_tokens_per_doc);
                }
                (vllm_score_url(&self.endpoint), body)
            }
        };

        let mut req = self
            .agent
            .post(&url)
            .header("content-type", "application/json");
        if let Some(key) = bearer {
            req = req.header("authorization", &format!("Bearer {key}"));
        }
        let mut resp = req
            .send(serde_json::to_vec(&body)?.as_slice())
            .with_context(|| format!("asking the reranker at {url}"))?;
        let text = resp
            .body_mut()
            .read_to_string()
            .context("reading the reranker's answer")?;
        let v: Value = serde_json::from_str(&text).context("the reranker's answer isn't JSON")?;
        let mut out = parse_scores(&self.protocol, &v, docs.len())?;
        if self.activation == "sigmoid" {
            for s in &mut out {
                *s = sigmoid(*s);
            }
        }
        Ok(out)
    }
}

fn build_agent(timeout_ms: u64) -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_millis(timeout_ms.max(1))))
        .build()
        .into()
}

fn normalize_protocol(p: &str) -> String {
    if p.is_empty() {
        "vllm".into()
    } else {
        p.to_string()
    }
}

fn normalize_activation(a: &str) -> String {
    if a.is_empty() {
        "none".into()
    } else {
        a.to_string()
    }
}

fn sigmoid(x: f64) -> f64 {
    if x >= 0.0 {
        1.0 / (1.0 + (-x).exp())
    } else {
        let e = x.exp();
        e / (1.0 + e)
    }
}

fn vllm_score_url(endpoint: &str) -> String {
    let ep = endpoint.trim_end_matches('/');
    if ep.ends_with("/score") {
        ep.to_string()
    } else {
        format!("{ep}/score")
    }
}

fn rerank_url(endpoint: &str) -> String {
    let ep = endpoint.trim_end_matches('/');
    if ep.ends_with("/rerank") || ep.ends_with("/reranking") {
        ep.to_string()
    } else if ep.ends_with("/v1") || ep.ends_with("/v2") {
        format!("{ep}/rerank")
    } else {
        format!("{ep}/v1/rerank")
    }
}

fn deepinfra_url(endpoint: &str, model: &str) -> String {
    let ep = endpoint.trim_end_matches('/');
    if crate::config::has_deepinfra_model_path(ep) {
        return ep.to_string();
    }
    let m = model.trim_start_matches('/');
    if ep.ends_with("/v1/inference") {
        format!("{ep}/{m}")
    } else if ep.ends_with("/v1") {
        format!("{ep}/inference/{m}")
    } else {
        format!("{ep}/v1/inference/{m}")
    }
}

fn parse_scores(protocol: &str, v: &Value, n: usize) -> Result<Vec<f64>> {
    if protocol == "deepinfra" {
        let scores = v
            .get("scores")
            .and_then(Value::as_array)
            .context("the deepinfra reranker's answer has no scores")?;
        if scores.len() != n {
            bail!("the reranker scored {} of {n} candidates", scores.len());
        }
        let mut out = Vec::with_capacity(n);
        for s in scores {
            let val = s
                .as_f64()
                .context("the deepinfra reranker returned a non-numeric score")?;
            if !val.is_finite() {
                bail!("the deepinfra reranker returned a non-finite score");
            }
            out.push(val);
        }
        return Ok(out);
    }

    let items = if protocol == "rerank" {
        v.get("results")
            .or_else(|| v.get("data"))
            .and_then(Value::as_array)
            .context("the reranker's answer has no results or data")?
    } else {
        v.get("data")
            .and_then(Value::as_array)
            .context("the reranker's answer has no data")?
    };

    let mut out = vec![f64::NAN; n];
    for d in items {
        let index = d.get("index").and_then(Value::as_u64);
        let score = if protocol == "rerank" {
            d.get("relevance_score")
                .or_else(|| d.get("score"))
                .and_then(Value::as_f64)
        } else {
            d.get("score").and_then(Value::as_f64)
        };
        let (Some(i), Some(s)) = (index, score) else {
            continue;
        };
        if s.is_finite()
            && let Some(slot) = out.get_mut(i as usize)
        {
            *slot = s;
        }
    }
    if out.iter().any(|s| s.is_nan()) {
        let scored = out.iter().filter(|s| !s.is_nan()).count();
        bail!("the reranker scored {scored} of {n} candidates");
    }
    Ok(out)
}

/// A reranker client; it keeps its connection between searches (the warm
/// process holds one), plus an optional Stage 2 cascade client.
pub struct Client {
    stage1: EndpointClient,
    stage2: Option<EndpointClient>,
    cfg: Reranker,
}

impl Client {
    pub fn new(cfg: &Reranker) -> Client {
        let stage1 = EndpointClient::from_stage1(cfg);
        let stage2 = cfg
            .stage2
            .enabled
            .then(|| EndpointClient::from_stage2(cfg, &cfg.stage2));
        Client {
            stage1,
            stage2,
            cfg: cfg.clone(),
        }
    }

    /// Stage 1: one score per document, in their order (higher is more relevant).
    pub fn score(&self, query: &str, docs: &[String]) -> Result<Vec<f64>> {
        self.stage1.score(query, docs)
    }

    /// Stage 2 configuration when `[reranker.stage2].enabled` is true.
    pub fn stage2_cfg(&self) -> Option<&RerankerStage2> {
        self.stage2.as_ref().map(|_| &self.cfg.stage2)
    }

    /// Stage 2: one score per shortlisted document, in their order.
    pub fn score_stage2(&self, query: &str, docs: &[String]) -> Result<Vec<f64>> {
        let Some(s2) = &self.stage2 else {
            bail!("stage2 reranker is not enabled");
        };
        s2.score(query, docs)
    }
}

/// The text the reranker reads for each id, in their order: the card, then
/// the best chunk (by the query's terms), clipped to `[reranker].doc_chars`.
pub fn texts(pg: &Pg, ids: &[String], terms: &[String]) -> Result<Vec<String>> {
    texts_clipped(pg, ids, terms, pg.cfg.reranker.doc_chars)
}

/// Like [`texts`], clipped to `max_chars` characters per document.
pub fn texts_clipped(
    pg: &Pg,
    ids: &[String],
    terms: &[String],
    max_chars: usize,
) -> Result<Vec<String>> {
    let rows = pg.query(
        "WITH q AS (SELECT tsq_or(plainto_tsquery('simple', t)) AS s, tsq_or(plainto_tsquery('english', t)) AS e
                    FROM unnest($2::text[]) AS t)
         SELECT e.id, e.kind, e.project, e.rel, e.title, e.seed, e.summary, e.why, e.symbols, e.name, e.signature,
                (SELECT c.text FROM chunks c
                 WHERE c.entity_id = split_part(e.id, '#', 1)
                   AND (e.kind = 'file' OR (e.line BETWEEN c.line_start AND c.line_end))
                 ORDER BY greatest(ts_rank_cd(c.tsv_simple, q.s), ts_rank_cd(c.tsv_en, q.e)) DESC, c.ord
                 LIMIT 1),
                e.asks
         FROM entities e, q WHERE e.id = ANY($1)",
        &[&ids, &terms],
    )?;
    let cfg = &pg.cfg;
    let mut by_id = std::collections::HashMap::new();
    for r in rows {
        let id: String = r.get(0);
        let kind: String = r.get(1);
        let (seed, summary): (String, String) = (r.get(5), r.get(6));
        let shown = if summary.is_empty() { seed } else { summary };
        let mut t = super::sync::card(
            &r.get::<_, String>(2),
            &r.get::<_, String>(3),
            &r.get::<_, String>(4),
            &shown,
            &r.get::<_, String>(7),
            &r.get::<_, String>(8),
            &r.get::<_, Vec<String>>(12),
            &cfg.cards,
        );
        if kind == "symbol" {
            // A symbol's card is its file's path and doc: add its own name
            // and signature.
            let (name, sig): (String, String) = (r.get(9), r.get(10));
            t = format!("{t}\n{kind} {}", if sig.is_empty() { name } else { sig });
        }
        if let Some(chunk) = r.get::<_, Option<String>>(11) {
            t.push_str("\n\n");
            t.push_str(&chunk);
        }
        by_id.insert(id, t.chars().take(max_chars).collect::<String>());
    }
    Ok(ids
        .iter()
        .map(|i| by_id.remove(i).unwrap_or_else(|| i.clone()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    fn serve_once(response_body: String) -> (String, std::thread::JoinHandle<(String, String)>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut req_head = String::new();
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
                req_head.push_str(&line);
            }
            let mut body = vec![0u8; content_len];
            reader.read_exact(&mut body).unwrap();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            stream.write_all(resp.as_bytes()).unwrap();
            (req_head, String::from_utf8(body).unwrap())
        });
        (format!("http://{addr}"), h)
    }

    #[test]
    fn rerank_protocol_sigmoid_and_url_normalization() {
        assert_eq!(
            vllm_score_url("http://127.0.0.1:8100"),
            "http://127.0.0.1:8100/score"
        );
        assert_eq!(
            vllm_score_url("http://127.0.0.1:8100/score"),
            "http://127.0.0.1:8100/score"
        );
        assert_eq!(
            rerank_url("http://127.0.0.1:8101"),
            "http://127.0.0.1:8101/v1/rerank"
        );
        assert_eq!(
            rerank_url("https://api.voyageai.com/v1"),
            "https://api.voyageai.com/v1/rerank"
        );
        assert_eq!(
            rerank_url("https://api.cohere.com/v2/rerank"),
            "https://api.cohere.com/v2/rerank"
        );
        assert_eq!(
            deepinfra_url("https://api.deepinfra.com", "Qwen/Qwen3-Reranker-4B"),
            "https://api.deepinfra.com/v1/inference/Qwen/Qwen3-Reranker-4B"
        );
        assert_eq!(
            deepinfra_url(
                "https://api.deepinfra.com/v1/inference/",
                "Qwen/Qwen3-Reranker-4B"
            ),
            "https://api.deepinfra.com/v1/inference/Qwen/Qwen3-Reranker-4B"
        );
        assert_eq!(
            deepinfra_url("https://api.deepinfra.com/v1", "Qwen/Qwen3-Reranker-4B"),
            "https://api.deepinfra.com/v1/inference/Qwen/Qwen3-Reranker-4B"
        );
        assert_eq!(
            deepinfra_url(
                "https://api.deepinfra.com/v1/inference/Qwen/Qwen3-Reranker-4B",
                ""
            ),
            "https://api.deepinfra.com/v1/inference/Qwen/Qwen3-Reranker-4B"
        );
        assert_eq!(sigmoid(-1000.0), 0.0);
        assert_eq!(sigmoid(1000.0), 1.0);
        let err = parse_scores(
            "rerank",
            &json!({"results":[{"index":0,"relevance_score":0.5},{"index":0,"relevance_score":0.9}]}),
            2,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("scored 1 of 2"), "{err}");

        let (ep, h) = serve_once(
            r#"{"results":[{"index":1,"relevance_score":0.0},{"index":0,"relevance_score":2.0}]}"#
                .into(),
        );
        let cfg = Reranker {
            enabled: true,
            endpoint: ep,
            model: "gte-distill".into(),
            protocol: "rerank".into(),
            activation: "sigmoid".into(),
            ..Default::default()
        };
        let client = Client::new(&cfg);
        let scores = client
            .score("find parser", &["doc a".into(), "doc b".into()])
            .unwrap();
        let (head, body) = h.join().unwrap();
        assert!(head.starts_with("POST /v1/rerank "));
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["query"], "find parser");
        assert_eq!(v["documents"], json!(["doc a", "doc b"]));
        assert!((scores[0] - sigmoid(2.0)).abs() < 1e-6);
        assert!((scores[1] - 0.5).abs() < 1e-6);
    }

    #[test]
    fn deepinfra_protocol_and_bearer_auth() {
        let (ep, h) = serve_once(r#"{"scores":[0.91,0.12]}"#.into());
        let cfg = Reranker {
            enabled: true,
            endpoint: ep,
            model: "Qwen/Qwen3-Reranker-4B".into(),
            protocol: "deepinfra".into(),
            ..Default::default()
        };
        let client = Client::new(&cfg);
        let scores = client
            .stage1
            .score_with_key(
                "cache invalidation",
                &["a".into(), "b".into()],
                Some("test-secret-token"),
            )
            .unwrap();
        let (head, body) = h.join().unwrap();
        assert!(head.starts_with("POST /v1/inference/Qwen/Qwen3-Reranker-4B "));
        assert!(
            head.to_ascii_lowercase()
                .contains("authorization: bearer test-secret-token"),
            "missing auth header: {head}"
        );
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["queries"], json!(["cache invalidation"]));
        assert_eq!(scores, vec![0.91, 0.12]);
        // Missing env var fails fast without hitting network.
        let bad = Reranker {
            api_key_env: "AGENT_INDEX_MISSING_KEY_XYZ".into(),
            ..cfg
        };
        let err = format!(
            "{:#}",
            Client::new(&bad).score("q", &["a".into()]).unwrap_err()
        );
        assert!(
            err.contains("AGENT_INDEX_MISSING_KEY_XYZ"),
            "expected missing env var error before network I/O, got: {err}"
        );
    }
}
