//! Agent checkpoints and leased tasks with fencing tokens (DRIP-003).
//!
//! The protocol a worker follows:
//!   1. read the task and its state version;
//!   2. in one write transaction: lease the task (gets a fencing token), record
//!      the action intent, write a checkpoint;
//!   3. commit, and only then perform the external action, passing the fencing
//!      token or a stable idempotency key to the external service;
//!   4. in one write transaction: record the outcome and the next checkpoint.
//!
//! If the worker cannot tell whether the action happened, it records `Uncertain`
//! and something reconciles later. Driply does not promise exactly-once effects.

use crate::{Change, Read, WriteTxn};
use driply_types::{decode_envelope, encode_envelope, tag, validate_id, Error, KeyBuf, Result, Value};

#[derive(Debug, Clone, PartialEq)]
pub struct Checkpoint {
    pub agent: String,
    pub version: u64,
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Leased,
    Completed,
    Failed,
    Uncertain,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::Leased => "leased",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
            TaskStatus::Uncertain => "uncertain",
        }
    }
    pub fn parse(s: &str) -> Result<TaskStatus> {
        Ok(match s {
            "pending" => TaskStatus::Pending,
            "leased" => TaskStatus::Leased,
            "completed" => TaskStatus::Completed,
            "failed" => TaskStatus::Failed,
            "uncertain" => TaskStatus::Uncertain,
            other => return Err(Error::invalid(format!("unknown task status {other:?}"))),
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Task {
    pub id: String,
    /// Incremented on every state change.
    pub version: u64,
    pub status: TaskStatus,
    /// Token of the most recent lease; 0 if never leased.
    pub fencing_token: u64,
    pub owner: Option<String>,
    pub lease_expires_ms: u64,
    pub payload: Value,
    /// What the current or last lease holder said it was about to do.
    pub intent: Value,
    pub outcome: Value,
}

fn checkpoint_key(ws: u64, agent: &str) -> Vec<u8> {
    KeyBuf::new(tag::CHECKPOINT, ws).tail(agent.as_bytes()).build()
}
fn task_key(ws: u64, id: &str) -> Vec<u8> {
    KeyBuf::new(tag::TASK, ws).tail(id.as_bytes()).build()
}

fn encode_task(t: &Task) -> Result<Vec<u8>> {
    let body = Value::map([
        ("status", Value::from(t.status.as_str())),
        ("fencing", Value::Int(t.fencing_token as i64)),
        ("owner", t.owner.clone().map_or(Value::Null, Value::Str)),
        ("lease_expires_ms", Value::Int(t.lease_expires_ms as i64)),
        ("payload", t.payload.clone()),
        ("intent", t.intent.clone()),
        ("outcome", t.outcome.clone()),
    ])
    .encode()?;
    Ok(encode_envelope(t.version, &body))
}

fn decode_task(id: &str, stored: &[u8]) -> Result<Task> {
    let (version, body) = decode_envelope(stored)?;
    let v = Value::decode(body)?;
    let bad = || Error::corrupt("malformed task record");
    let int = |f: &str| v.get(f).and_then(Value::as_int).map(|i| i as u64).ok_or_else(bad);
    Ok(Task {
        id: id.to_string(),
        version,
        status: TaskStatus::parse(v.get("status").and_then(Value::as_str).ok_or_else(bad)?).map_err(|_| bad())?,
        fencing_token: int("fencing")?,
        owner: v.get("owner").and_then(Value::as_str).map(str::to_string),
        lease_expires_ms: int("lease_expires_ms")?,
        payload: v.get("payload").cloned().ok_or_else(bad)?,
        intent: v.get("intent").cloned().ok_or_else(bad)?,
        outcome: v.get("outcome").cloned().ok_or_else(bad)?,
    })
}

/// State read operations, on read and write transactions alike.
pub trait StateRead: Read {
    fn checkpoint_get(&self, agent: &str) -> Result<Option<Checkpoint>> {
        validate_id("agent", agent)?;
        match self.kv().get(&checkpoint_key(self.workspace(), agent))? {
            None => Ok(None),
            Some(stored) => {
                let (version, body) = decode_envelope(&stored)?;
                Ok(Some(Checkpoint { agent: agent.to_string(), version, payload: Value::decode(body)? }))
            }
        }
    }

    fn task(&self, id: &str) -> Result<Option<Task>> {
        validate_id("task id", id)?;
        match self.kv().get(&task_key(self.workspace(), id))? {
            None => Ok(None),
            Some(stored) => Ok(Some(decode_task(id, &stored)?)),
        }
    }
}

impl<T: Read + ?Sized> StateRead for T {}

impl WriteTxn<'_> {
    /// Compare-and-set an agent's checkpoint. `expected_version` is the version the
    /// caller last read (0 for "no checkpoint yet"); a mismatch is `Conflict`.
    /// Returns the new version.
    pub fn checkpoint(&mut self, agent: &str, expected_version: u64, payload: &Value) -> Result<u64> {
        validate_id("agent", agent)?;
        let key = checkpoint_key(self.ws, agent);
        let old = self.kv.get(&key)?;
        let current = match &old {
            Some(stored) => decode_envelope(stored)?.0,
            None => 0,
        };
        if current != expected_version {
            return Err(Error::conflict(format!(
                "checkpoint for {agent:?} is at version {current}, expected {expected_version}"
            )));
        }
        let next = current
            .checked_add(1)
            .ok_or_else(|| Error::corrupt(format!("checkpoint for {agent:?} has no version left")))?;
        let stored = encode_envelope(next, &payload.encode()?);
        self.put_tracked(&key, &stored, old.map(|o| o.len()))?;
        self.note(Change::Checkpoint { agent: agent.to_string(), version: next })?;
        Ok(next)
    }

    fn load_task(&self, id: &str) -> Result<(Task, usize)> {
        validate_id("task id", id)?;
        let stored = self
            .kv
            .get(&task_key(self.ws, id))?
            .ok_or_else(|| Error::invalid(format!("task {id:?} does not exist")))?;
        Ok((decode_task(id, &stored)?, stored.len()))
    }

    fn store_task(&mut self, task: &mut Task, old_len: Option<usize>) -> Result<()> {
        task.version = task.version.checked_add(1).ok_or_else(|| Error::corrupt("task has no version left"))?;
        let stored = encode_task(task)?;
        self.put_tracked(&task_key(self.ws, &task.id), &stored, old_len)?;
        self.note(Change::Task { id: task.id.clone(), version: task.version })
    }

    /// Create a pending task. `Conflict` if the ID is taken.
    pub fn task_create(&mut self, id: &str, payload: &Value) -> Result<Task> {
        validate_id("task id", id)?;
        if self.kv.get(&task_key(self.ws, id))?.is_some() {
            return Err(Error::conflict(format!("task {id:?} already exists")));
        }
        let mut task = Task {
            id: id.to_string(),
            version: 0,
            status: TaskStatus::Pending,
            fencing_token: 0,
            owner: None,
            lease_expires_ms: 0,
            payload: payload.clone(),
            intent: Value::Null,
            outcome: Value::Null,
        };
        self.store_task(&mut task, None)?;
        Ok(task)
    }

    /// Lease a task to `worker` until `now_ms + ttl_ms`, recording its action intent.
    ///
    /// Allowed when the task is pending, or leased with an expired lease
    /// (reassignment). Returns the task carrying a fresh fencing token that is
    /// larger than every token issued before in this workspace.
    pub fn task_lease(&mut self, id: &str, worker: &str, ttl_ms: u64, now_ms: u64, intent: &Value) -> Result<Task> {
        validate_id("worker", worker)?;
        let (mut task, old_len) = self.load_task(id)?;
        match task.status {
            TaskStatus::Pending => {}
            TaskStatus::Leased if now_ms >= task.lease_expires_ms => {}
            TaskStatus::Leased => {
                return Err(Error::conflict(format!(
                    "task {id:?} is leased to {:?} until {}",
                    task.owner.as_deref().unwrap_or(""),
                    task.lease_expires_ms
                )))
            }
            TaskStatus::Uncertain => {
                return Err(Error::conflict(format!(
                    "task {id:?} has an uncertain outcome; reconcile it before leasing again"
                )))
            }
            done => return Err(Error::conflict(format!("task {id:?} is already {}", done.as_str()))),
        }
        task.status = TaskStatus::Leased;
        task.fencing_token = self.bump("fencing")?;
        task.owner = Some(worker.to_string());
        task.lease_expires_ms = now_ms.saturating_add(ttl_ms);
        task.intent = intent.clone();
        self.store_task(&mut task, Some(old_len))?;
        Ok(task)
    }

    /// Record the result of a leased task as `Completed`, `Failed` or `Uncertain`.
    /// The caller must present the fencing token of the current lease; a worker
    /// whose lease was reassigned holds a stale token and gets `Conflict`.
    pub fn task_finish(&mut self, id: &str, fencing_token: u64, status: TaskStatus, outcome: &Value) -> Result<Task> {
        if !matches!(status, TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Uncertain) {
            return Err(Error::invalid("a task finishes as completed, failed or uncertain"));
        }
        let (mut task, old_len) = self.load_task(id)?;
        if task.status != TaskStatus::Leased || task.fencing_token != fencing_token {
            return Err(Error::conflict(format!(
                "stale fencing token {fencing_token} for task {id:?} (status {}, current token {})",
                task.status.as_str(),
                task.fencing_token
            )));
        }
        task.status = status;
        task.outcome = outcome.clone();
        self.store_task(&mut task, Some(old_len))?;
        Ok(task)
    }

    /// Resolve an `Uncertain` task once the real outcome is known: back to
    /// `Pending` (the action did not happen), or to `Completed` / `Failed`.
    pub fn task_reconcile(&mut self, id: &str, status: TaskStatus, outcome: &Value) -> Result<Task> {
        if !matches!(status, TaskStatus::Pending | TaskStatus::Completed | TaskStatus::Failed) {
            return Err(Error::invalid("reconcile to pending, completed or failed"));
        }
        let (mut task, old_len) = self.load_task(id)?;
        if task.status != TaskStatus::Uncertain {
            return Err(Error::conflict(format!("task {id:?} is {}, not uncertain", task.status.as_str())));
        }
        task.status = status;
        task.outcome = outcome.clone();
        if status == TaskStatus::Pending {
            task.owner = None;
            task.lease_expires_ms = 0;
        }
        self.store_task(&mut task, Some(old_len))?;
        Ok(task)
    }
}
