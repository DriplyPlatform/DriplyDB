//! The DriplyQL `search` stage (cargo feature `ql`).
//!
//! ```ignore
//! let source = QlSearch::new(&index, Access::principals(["alice"]));
//! let tx = db.read()?;
//! let out = driply_ql::run_with(&tx, "from docs | search $q | limit 10", &params, &opts, Some(&source))?;
//! ```
//!
//! Every match is re-checked in the query's own transaction by
//! [`SearchIndex::search_in`]: a deleted record, a record changed since it was indexed,
//! or one `access` does not permit is dropped. DriplyQL then reads each match from the
//! same transaction, so later stages see exactly what the re-check saw.

use crate::doc::{Access, Embedder};
use crate::index::{KeywordEngine, SearchIndex, SearchRequest};
use driply_core::Read;
use driply_ql::{IndexLag, SearchHit, SearchOutput, SearchSource};
use driply_types::{Error, Result};

/// A [`SearchIndex`] seen by DriplyQL on behalf of one caller.
pub struct QlSearch<'a> {
    index: &'a SearchIndex,
    access: Access,
    embedder: Option<&'a dyn Embedder>,
}

impl<'a> QlSearch<'a> {
    /// Keyword search, as `access` permits. The embedding application fills `access`
    /// in from the authenticated caller.
    pub fn new(index: &'a SearchIndex, access: Access) -> QlSearch<'a> {
        QlSearch { index, access, embedder: None }
    }

    /// Also embed the query text with `embedder` and combine keyword and vector
    /// matches (reciprocal rank fusion). The embedder must be the index's model.
    pub fn with_embedder(mut self, embedder: &'a dyn Embedder) -> QlSearch<'a> {
        self.embedder = Some(embedder);
        self
    }
}

impl SearchSource for QlSearch<'_> {
    fn search(&self, tx: &dyn Read, collection: &str, text: &str, limit: usize) -> Result<SearchOutput> {
        let keyword = self.index.config().keyword != KeywordEngine::None;
        let mut request = match (self.embedder, &self.index.config().vector) {
            (Some(e), Some(v)) => {
                if e.model_id() != v.model {
                    return Err(Error::invalid(format!(
                        "the query embedder is {:?} but the index holds {:?} vectors",
                        e.model_id(),
                        v.model
                    )));
                }
                let vector = e.embed(&[text])?.pop().ok_or_else(|| Error::invalid("the embedder returned nothing"))?;
                if keyword {
                    SearchRequest::hybrid(text, vector, limit)
                } else {
                    SearchRequest::vector(vector, limit)
                }
            }
            _ => SearchRequest::keyword(text, limit),
        };
        request = request.in_collections([collection]);
        let found = self.index.search_in(tx, &request, &self.access)?;
        Ok(SearchOutput {
            hits: found.hits.into_iter().map(|h| SearchHit { id: h.document.id, score: f64::from(h.score) }).collect(),
            lag: IndexLag { events_behind: found.lag.events_behind, rebuilding: found.lag.rebuilding },
        })
    }

    fn describe(&self) -> String {
        let config = self.index.config();
        let keyword = match config.keyword {
            KeywordEngine::None => "no keyword index",
            KeywordEngine::Basic => "keyword: built-in BM25",
            KeywordEngine::Tantivy => "keyword: Tantivy BM25",
        };
        let vector = match (&config.vector, self.embedder) {
            (Some(v), Some(_)) => {
                format!(", vector: {:?} {} dimensions, {:?}, fused by rank", v.engine, v.dimensions, v.model)
            }
            (Some(_), None) => ", vector index not used (no query embedder)".to_string(),
            (None, _) => String::new(),
        };
        format!("index {:?} ({keyword}{vector})", config.name)
    }
}
