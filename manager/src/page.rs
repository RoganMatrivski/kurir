use std::fmt::Write;

use kurir_ai2_proto::{RunStatus, WorkerInfo};
use uuid::Uuid;

const HEAD: &str = r#"<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width">
<meta http-equiv="refresh" content="5">
<title>kurir-ai2</title>
<style>
:root { color-scheme: light dark }
body { font: 15px/1.5 system-ui, sans-serif; max-width: 70rem; margin: 2rem auto; padding: 0 1rem }
table { border-collapse: collapse; width: 100%; margin-bottom: 2rem }
th, td { text-align: left; padding: .35rem .75rem .35rem 0; border-bottom: 1px solid #8884; vertical-align: top }
td:first-child { font-family: ui-monospace, monospace; font-size: 13px }
.stuck, .fatal, .dead { font-weight: 600 }
</style>
<h1>kurir-ai2</h1>
"#;

/// The whole dashboard. Refreshes itself every 5 seconds.
pub fn render(workers: &[WorkerInfo], runs: &[(Uuid, RunStatus)]) -> String {
    let mut page = HEAD.to_owned();
    page += "<h2>Workers</h2>\n<table><tr><th>Name<th>Tags\n";
    for worker in workers {
        let tags: Vec<_> = worker.tags.0.iter().map(|t| t.to_string()).collect();
        let (name, tags) = (escape(&worker.name), escape(&tags.join(", ")));
        let _ = writeln!(page, "<tr><td>{name}<td>{tags}");
    }
    page += "</table>\n";
    if workers.is_empty() {
        page += "<p>No worker is alive.\n";
    }

    page += "<h2>Runs</h2>\n<table><tr><th>Run<th>State<th>Step<th>Why\n";
    for (root, run) in runs {
        let (state, why) = if run.is_stuck(workers) {
            let lane = run.needs.lane();
            ("stuck".to_owned(), format!("no live worker serves {lane}"))
        } else {
            let state = format!("{:?}", run.state).to_lowercase();
            (state, run.error.clone().unwrap_or_default())
        };
        let (step, why) = (escape(&run.step), escape(&why));
        let _ = writeln!(
            page,
            "<tr><td>{root}<td class=\"{state}\">{state}<td>{step}<td>{why}"
        );
    }
    page += "</table>\n";
    if runs.is_empty() {
        page += "<p>No runs in the last week.\n";
    }
    page
}

/// Names and errors come from other machines.
fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use kurir_ai2_proto::{Needs, RunState, Tags};

    fn run(state: RunState, needs: &[&str], error: Option<&str>) -> (Uuid, RunStatus) {
        let status = RunStatus {
            state,
            step: "ocr".into(),
            index: 0,
            needs: Needs(needs.iter().map(|t| t.parse().unwrap()).collect()),
            error: error.map(Into::into),
        };
        (Uuid::nil(), status)
    }

    #[test]
    fn says_why_a_step_is_stuck() {
        let worker = WorkerInfo {
            name: "plain".into(),
            tags: Tags::default(),
        };
        let page = render(&[worker], &[run(RunState::Queued, &["gpu:cuda"], None)]);
        assert!(page.contains("no live worker serves q:gpu:cuda"));
    }

    #[test]
    fn text_from_nodes_is_escaped() {
        let page = render(&[], &[run(RunState::Fatal, &[], Some("<script>\"&"))]);
        assert!(page.contains("&lt;script&gt;&quot;&amp;"));
        assert!(!page.contains("<script>"));
    }
}
