use chrono::{DateTime, Utc};
use std::str::FromStr;

/// Standard 5-field cron (`minute hour day-of-month month day-of-week`), evaluated in UTC.
pub fn validate_cron(expr: &str) -> Result<(), String> {
    parse(expr)
        .map(|_| ())
        .map_err(|e| format!("invalid schedule_cron '{expr}': {e}"))
}

pub fn next_run(expr: &str, after: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let schedule = parse(expr).map_err(|e| format!("invalid schedule_cron '{expr}': {e}"))?;
    schedule
        .after(&after)
        .next()
        .ok_or_else(|| format!("schedule_cron '{expr}' has no upcoming run"))
}

fn parse(expr: &str) -> Result<cron::Schedule, String> {
    let trimmed = expr.trim();
    let fields: Vec<&str> = trimmed.split_whitespace().collect();
    if fields.len() != 5 {
        return Err("expected 5 fields: minute hour day-of-month month day-of-week".into());
    }
    // The cron crate includes seconds; Ricochet's public contract is standard 5-field cron.
    cron::Schedule::from_str(&format!("0 {}", fields.join(" "))).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn next_run_every_15_minutes() {
        let now = Utc.with_ymd_and_hms(2026, 12, 30, 16, 7, 12).unwrap();
        let next = next_run("*/15 * * * *", now).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 30, 16, 15, 0).unwrap());
    }

    #[test]
    fn rejects_non_five_field_cron() {
        assert!(validate_cron("0 */15 * * * *").is_err());
        assert!(validate_cron("not a cron").is_err());
        assert!(validate_cron("0 9 * * 1-5").is_ok());
    }
}
