use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Needs;

/// The ticket that travels through the queues. Never holds file bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job<P> {
    /// One id for the whole run. Never changes.
    pub root: Uuid,
    /// How many steps are already done.
    pub index: u32,
    /// Steps still to do. `slip[0]` is the current one.
    pub slip: Vec<Step>,
    pub payload: P,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    pub name: String,
    #[serde(default)]
    pub needs: Needs,
}

impl<P> Job<P> {
    pub fn new(root: Uuid, slip: Vec<Step>, payload: P) -> Self {
        Self {
            root,
            index: 0,
            slip,
            payload,
        }
    }

    pub fn current(&self) -> Option<&Step> {
        self.slip.first()
    }

    /// The ticket for the step after this one, or `None` if this was the last.
    pub fn next(&self, payload: P) -> Option<Self> {
        let slip = self.slip.get(1..).filter(|rest| !rest.is_empty())?;
        Some(Self {
            root: self.root,
            index: self.index + 1,
            slip: slip.to_vec(),
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn job() -> Job<String> {
        let slip = json!([{"name": "fetch"}, {"name": "ocr", "needs": ["gpu:cuda"]}]);
        Job::new(
            Uuid::from_u128(7),
            serde_json::from_value(slip).unwrap(),
            "a".into(),
        )
    }

    /// Tickets outlive deploys, so changing this format breaks queued jobs.
    #[test]
    fn json_format_is_pinned() {
        let expected = json!({
            "root": "00000000-0000-0000-0000-000000000007",
            "index": 0,
            "slip": [
                {"name": "fetch", "needs": []},
                {"name": "ocr", "needs": ["gpu:cuda"]},
            ],
            "payload": "a",
        });
        assert_eq!(serde_json::to_value(job()).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<Job<String>>(expected).unwrap(),
            job()
        );
    }

    #[test]
    fn slip_shrinks_until_done() {
        let second = job().next("b".into()).unwrap();
        assert_eq!((second.root, second.index), (job().root, 1));
        assert_eq!(second.current().unwrap().name, "ocr");
        assert_eq!(second.payload, "b");
        assert_eq!(second.next("c".into()), None);
    }

    #[test]
    fn empty_slip_has_nothing_to_do() {
        let empty = Job::new(Uuid::nil(), vec![], ());
        assert_eq!(empty.current(), None);
        assert_eq!(empty.next(()), None);
    }
}
