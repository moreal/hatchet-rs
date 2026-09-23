//! The PASS/FAIL/SKIP table `e2e-check` prints.

use std::fmt::Write as _;
use std::time::Duration;

/// How one scenario ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// It showed what it set out to show.
    Pass,
    /// It did not; the detail says why.
    Fail,
    /// It does not apply to this engine; the detail says why. Not a failure.
    Skip,
}

impl Status {
    /// `"PASS"`, `"FAIL"` or `"SKIP"`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail => "FAIL",
            Self::Skip => "SKIP",
        }
    }
}

/// One scenario's line in the table.
#[derive(Clone, Debug)]
pub struct Row {
    /// The scenario, e.g. `"durable-event"`.
    pub name: &'static str,
    /// How it ended.
    pub status: Status,
    /// What it saw, or why it failed or was skipped.
    pub detail: String,
    /// How long it took.
    pub elapsed: Duration,
}

impl Row {
    /// A row.
    #[must_use]
    pub fn new(
        name: &'static str,
        status: Status,
        detail: impl Into<String>,
        elapsed: Duration,
    ) -> Self {
        Self {
            name,
            status,
            detail: detail.into(),
            elapsed,
        }
    }

    /// This row, turned into a failure if `forced` names it — what
    /// `E2E_FORCE_FAIL` does, to show the failure path end to end. The
    /// original result stays in the detail.
    #[must_use]
    pub fn forced(self, forced: Option<&str>) -> Self {
        if forced != Some(self.name) {
            return self;
        }
        let detail = format!(
            "forced to fail by E2E_FORCE_FAIL (it was {}: {})",
            self.status.as_str(),
            self.detail
        );
        Self {
            status: Status::Fail,
            detail,
            ..self
        }
    }
}

/// Every row so far.
#[derive(Debug, Default)]
pub struct Report {
    rows: Vec<Row>,
}

impl Report {
    /// Adds a row.
    pub fn push(&mut self, row: Row) {
        self.rows.push(row);
    }

    /// How many rows ended as `status`.
    #[must_use]
    pub fn count(&self, status: Status) -> usize {
        self.rows.iter().filter(|row| row.status == status).count()
    }

    /// The table, one line per row, and a line of totals.
    #[must_use]
    pub fn render(&self) -> String {
        let width = self
            .rows
            .iter()
            .map(|row| row.name.len())
            .max()
            .unwrap_or(0)
            .max("SCENARIO".len());
        let mut out = String::new();
        let _ = writeln!(
            out,
            "{:<width$}  {:<6}  {:>7}  DETAIL",
            "SCENARIO", "RESULT", "TIME"
        );
        for row in &self.rows {
            let _ = writeln!(
                out,
                "{:<width$}  {:<6}  {:>6.1}s  {}",
                row.name,
                row.status.as_str(),
                row.elapsed.as_secs_f64(),
                row.detail
            );
        }
        let _ = writeln!(
            out,
            "{} scenario(s): {} passed, {} failed, {} skipped",
            self.rows.len(),
            self.count(Status::Pass),
            self.count(Status::Fail),
            self.count(Status::Skip)
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Report, Row, Status};

    fn row(name: &'static str, status: Status) -> Row {
        Row::new(name, status, "detail", Duration::from_millis(1500))
    }

    #[test]
    fn forcing_turns_the_named_row_into_a_failure_and_keeps_what_it_was() {
        let forced = row("batch", Status::Pass).forced(Some("batch"));
        assert_eq!(forced.status, Status::Fail);
        assert_eq!(
            forced.detail,
            "forced to fail by E2E_FORCE_FAIL (it was PASS: detail)"
        );
    }

    #[test]
    fn forcing_leaves_every_other_row_alone() {
        let kept = row("batch", Status::Skip).forced(Some("cancel"));
        assert_eq!(kept.status, Status::Skip);
        assert_eq!(kept.detail, "detail");
        assert_eq!(row("batch", Status::Pass).forced(None).status, Status::Pass);
    }

    #[test]
    fn the_table_has_every_row_and_the_totals() {
        let mut report = Report::default();
        report.push(row("worker-registered", Status::Pass));
        report.push(row("batch", Status::Skip));
        report.push(row("cancel", Status::Fail));
        let table = report.render();
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.len(), 5, "{table}");
        assert!(lines[0].starts_with("SCENARIO"), "{table}");
        assert!(lines[1].starts_with("worker-registered  PASS"), "{table}");
        assert!(lines[1].contains("1.5s"), "{table}");
        assert!(lines[3].starts_with("cancel             FAIL"), "{table}");
        assert_eq!(lines[4], "3 scenario(s): 1 passed, 1 failed, 1 skipped");
        assert_eq!(report.count(Status::Fail), 1);
    }
}
