use serde::{Deserialize, Serialize};

use crate::{Needs, Tags};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunState {
    /// Waiting in a queue, including between retries.
    Queued,
    Running,
    Finished,
    /// Bad input. Trying again won't help.
    Fatal,
    /// Out of retries. Worth trying again later.
    Dead,
}

impl RunState {
    pub fn is_over(self) -> bool {
        matches!(self, Self::Finished | Self::Fatal | Self::Dead)
    }
}

/// Where a run is, as stored at `status:<root>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunStatus {
    pub state: RunState,
    pub step: String,
    pub index: u32,
    /// Needs of the current step, so a reader can tell if any worker covers it.
    pub needs: Needs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl RunStatus {
    /// Waiting for a worker that isn't there.
    pub fn is_stuck(&self, live: &[WorkerInfo]) -> bool {
        !self.state.is_over() && !live.iter().any(|w| self.needs.satisfied_by(&w.tags))
    }
}

/// A worker that's alive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerInfo {
    pub name: String,
    pub tags: Tags,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn json_format_is_pinned() {
        let status = RunStatus {
            state: RunState::Fatal,
            step: "ocr".into(),
            index: 1,
            needs: Needs::default(),
            error: Some("not an image".into()),
        };
        let expected = json!({
            "state": "fatal", "step": "ocr", "index": 1, "needs": [], "error": "not an image",
        });
        assert_eq!(serde_json::to_value(&status).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<RunStatus>(expected).unwrap(),
            status
        );
    }

    #[test]
    fn stuck_means_no_live_worker_covers_the_needs() {
        let gpu: crate::Tag = "gpu:cuda".parse().unwrap();
        let mut status = RunStatus {
            state: RunState::Queued,
            step: "ocr".into(),
            index: 0,
            needs: Needs([gpu.clone()].into()),
            error: None,
        };
        let worker = |tags: Tags| WorkerInfo {
            name: "w".into(),
            tags,
        };
        assert!(status.is_stuck(&[]));
        assert!(status.is_stuck(&[worker(Tags::default())]));
        assert!(!status.is_stuck(&[worker(Tags([gpu].into()))]));
        status.state = RunState::Dead;
        assert!(!status.is_stuck(&[]));
    }
}
