//! Format migrations (ADR 0004). EXPERIMENTAL: the API may change before the first
//! real migration ships.
//!
//! A [`MigrationPlan`] is an ordered, gap-free list of steps, each taking a file from
//! version N to N+1. Each step runs in its own write transaction together with the
//! version bump, so a failure or crash leaves the file at the old version.

use crate::{meta_key, read_u64, write_u64, Backend, Error, Result};
use driply_storage::KvWrite;

/// One upgrade from format version `from` to `from + 1`.
#[derive(Clone, Copy)]
pub struct MigrationStep {
    pub from: u64,
    pub name: &'static str,
    /// Rewrites data for the new version. It must not touch `meta/format_version`;
    /// the framework bumps it in the same transaction. Returning `Err` discards the
    /// whole step.
    pub apply: fn(&mut dyn KvWrite) -> Result<()>,
}

/// Steps from the oldest supported version up to the version this build writes.
#[derive(Clone)]
pub struct MigrationPlan {
    oldest: u64,
    steps: Vec<MigrationStep>,
}

/// Steps this build ships. Empty while the format is still version 1.
const BUILTIN_STEPS: &[MigrationStep] = &[];

impl MigrationPlan {
    /// `steps[i].from` must equal `oldest + i`: no gaps, repeats or reordering.
    pub fn new(oldest: u64, steps: Vec<MigrationStep>) -> Result<MigrationPlan> {
        for (i, s) in steps.iter().enumerate() {
            if s.from != oldest + i as u64 {
                return Err(Error::invalid(format!(
                    "migration step {:?} upgrades from version {} but position {i} needs {}",
                    s.name,
                    s.from,
                    oldest + i as u64
                )));
            }
        }
        Ok(MigrationPlan { oldest, steps })
    }

    /// The plan of this build: oldest supported version 1, target `FORMAT_VERSION`.
    pub fn current() -> MigrationPlan {
        MigrationPlan { oldest: 1, steps: BUILTIN_STEPS.to_vec() }
    }

    pub fn oldest(&self) -> u64 {
        self.oldest
    }

    /// The version a file has after the whole plan ran.
    pub fn target(&self) -> u64 {
        self.oldest + self.steps.len() as u64
    }
}

/// What to do with a file older than the plan's target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MigrationPolicy {
    /// Refuse with an explanatory error; the file is not touched.
    #[default]
    Refuse,
    /// Run the missing steps.
    Migrate,
}

/// Read-only decision: `Ok(Some(found))` if steps must run from `found`, `Ok(None)` if
/// the file is new or already current, `Err` if the open must be refused.
pub(crate) fn check(
    backend: &dyn Backend,
    plan: &MigrationPlan,
    policy: MigrationPolicy,
    workspace: Option<u64>,
) -> Result<Option<u64>> {
    let target = plan.target();
    let r = backend.read()?;
    let Some(found) = read_u64(&*r, &meta_key("format_version"))? else { return Ok(None) };
    {
        if found > target {
            return Err(Error::invalid(format!(
                "database format version {found} was written by a newer version of Driply; this build reads up to {target}. \
                 Upgrade Driply; the file was not changed"
            )));
        }
        if let (Some(want), Some(have)) = (workspace, read_u64(&*r, &meta_key("workspace"))?) {
            if want != have {
                return Err(Error::Unauthorized(format!("database belongs to workspace {have}, not {want}")));
            }
        }
        if found < target {
            if read_u64(&*r, &meta_key("migration_state"))?.unwrap_or(0) != 0 {
                return Err(Error::invalid("database has an unfinished migration; this build cannot resume it"));
            }
            if found < plan.oldest {
                return Err(Error::invalid(format!(
                    "database format version {found} is older than the oldest this build can migrate ({}); the file was not changed",
                    plan.oldest
                )));
            }
            if policy == MigrationPolicy::Refuse {
                return Err(Error::invalid(format!(
                    "database format version {found} is older than this build's {target}; it must be migrated first. \
                     Open it with migration enabled (and a backup); the file was not changed"
                )));
            }
        }
    }
    Ok((found < target).then_some(found))
}

/// Brings the file to `plan.target()`, or refuses without writing anything.
pub(crate) fn run(
    backend: &dyn Backend,
    plan: &MigrationPlan,
    policy: MigrationPolicy,
    workspace: Option<u64>,
) -> Result<()> {
    let Some(found) = check(backend, plan, policy, workspace)? else { return Ok(()) };
    for step in &plan.steps[(found.saturating_sub(plan.oldest)) as usize..] {
        let mut kv = backend.write()?;
        let key = meta_key("format_version");
        let now = read_u64(&*kv, &key)?.unwrap_or(0);
        if now != step.from {
            return Err(Error::conflict(format!(
                "format version is {now} but step {:?} needs {}; another process changed the file",
                step.name, step.from
            )));
        }
        (step.apply)(&mut *kv)?;
        if read_u64(&*kv, &key)? != Some(step.from) {
            return Err(Error::corrupt(format!("migration step {:?} modified format_version itself", step.name)));
        }
        write_u64(&mut *kv, &key, step.from + 1)?;
        kv.commit()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_plan_targets_the_format_version_this_build_writes() {
        // Adding a step without raising FORMAT_VERSION (or the reverse) fails here.
        assert_eq!(MigrationPlan::current().target(), crate::FORMAT_VERSION);
        assert_eq!(MigrationPlan::current().oldest(), 1);
    }

    fn noop(_: &mut dyn KvWrite) -> Result<()> {
        Ok(())
    }

    #[test]
    fn plan_rejects_gaps_repeats_and_reordering() {
        let s = |from| MigrationStep { from, name: "s", apply: noop };
        assert!(MigrationPlan::new(1, vec![s(1), s(2), s(3)]).is_ok());
        assert!(MigrationPlan::new(1, vec![s(1), s(3)]).is_err());
        assert!(MigrationPlan::new(1, vec![s(1), s(1)]).is_err());
        assert!(MigrationPlan::new(1, vec![s(2), s(1)]).is_err());
        assert!(MigrationPlan::new(2, vec![s(1)]).is_err());
        assert_eq!(MigrationPlan::new(2, vec![s(2), s(3)]).unwrap().target(), 4);
    }
}
