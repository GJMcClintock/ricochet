use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// A fuzzy suggestion between two column/field names. `score` is 0..1.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PairSuggestion {
    pub source_column: String,
    pub destination_field: String,
    pub score: f64,
    pub confidence: String,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TripleSuggestion {
    pub raw_column: Option<String>,
    pub model_column: String,
    pub destination_field: Option<String>,
    pub raw_score: Option<f64>,
    pub destination_score: Option<f64>,
}

/// Greedy one-to-one matching by score. Exact normalized names win, then aliases/token overlap,
/// then edit-distance similarity. Pure and deterministic so it is cheap to test and reason about.
pub fn suggest(source: &[String], destination: &[String]) -> Vec<PairSuggestion> {
    let src: Vec<(String, NameForm)> = source
        .iter()
        .map(|s| (s.clone(), NameForm::new(s)))
        .collect();
    let dst: Vec<(String, NameForm)> = destination
        .iter()
        .map(|s| (s.clone(), NameForm::new(s)))
        .collect();
    let mut candidates = Vec::new();
    for (si, (_, sf)) in src.iter().enumerate() {
        for (di, (_, df)) in dst.iter().enumerate() {
            if let Some((score, reason)) = score(sf, df) {
                if score >= 0.72 {
                    candidates.push((score, si, di, reason));
                }
            }
        }
    }
    candidates.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.1.cmp(&b.1))
            .then(a.2.cmp(&b.2))
    });
    let mut used_src = HashSet::new();
    let mut used_dst = HashSet::new();
    let mut out = Vec::new();
    for (score, si, di, reason) in candidates {
        if used_src.contains(&si) || used_dst.contains(&di) {
            continue;
        }
        used_src.insert(si);
        used_dst.insert(di);
        out.push(PairSuggestion {
            source_column: src[si].0.clone(),
            destination_field: dst[di].0.clone(),
            score: (score * 100.0).round() / 100.0,
            confidence: confidence(score).to_string(),
            reason,
        });
    }
    out.sort_by(|a, b| {
        a.source_column
            .to_lowercase()
            .cmp(&b.source_column.to_lowercase())
    });
    out
}

/// Raw -> model -> destination suggestions. Destination matches drive the rows; raw matches are
/// attached where possible so the first pass is immediately runnable for well-named schemas.
pub fn suggest_triple(
    raw: &[String],
    model: &[String],
    destination: &[String],
) -> Vec<TripleSuggestion> {
    let model_to_raw: HashMap<String, PairSuggestion> = suggest(raw, model)
        .into_iter()
        .map(|p| (p.destination_field.clone(), p))
        .collect();
    let model_to_dest: HashMap<String, PairSuggestion> = suggest(model, destination)
        .into_iter()
        .map(|p| (p.source_column.clone(), p))
        .collect();
    let mut out = Vec::new();
    for col in model {
        let raw_match = model_to_raw.get(col);
        let dest_match = model_to_dest.get(col);
        if raw_match.is_none() && dest_match.is_none() {
            continue;
        }
        out.push(TripleSuggestion {
            raw_column: raw_match.map(|p| p.source_column.clone()),
            model_column: col.clone(),
            destination_field: dest_match.map(|p| p.destination_field.clone()),
            raw_score: raw_match.map(|p| p.score),
            destination_score: dest_match.map(|p| p.score),
        });
    }
    out
}

fn confidence(score: f64) -> &'static str {
    if score >= 0.999 {
        "high"
    } else if score >= 0.8 {
        "medium"
    } else {
        "low"
    }
}

fn score(a: &NameForm, b: &NameForm) -> Option<(f64, String)> {
    if a.tokens == b.tokens {
        return Some((1.0, "exact normalized name".into()));
    }
    let smaller = a.tokens.len().min(b.tokens.len());
    let larger = a.tokens.len().max(b.tokens.len());
    let shared = a.tokens.intersection(&b.tokens).count();
    let jaccard = shared as f64 / (a.tokens.len() + b.tokens.len() - shared) as f64;
    let ratio = similarity(&a.compact, &b.compact);
    if shared > 0 {
        // A token subset is a strong signal ("billing_street" -> "Street" is weaker than
        // "billing_street" -> "BillingStreet", so the subset score scales with coverage).
        let subset = if shared == smaller {
            0.76 + 0.14 * (smaller as f64 / larger as f64)
        } else {
            0.0
        };
        let blended = (jaccard * 0.75 + ratio * 0.25).max(subset);
        if blended >= 0.72 {
            let reason = if subset > 0.0 {
                "token subset"
            } else {
                "token and spelling similarity"
            };
            return Some((blended.min(0.99), reason.into()));
        }
    }
    let edit_score = ratio * 0.85;
    if edit_score >= 0.74 {
        Some((edit_score.min(0.99), "spelling similarity".into()))
    } else {
        None
    }
}

#[derive(Debug)]
struct NameForm {
    tokens: HashSet<String>,
    compact: String,
}

impl NameForm {
    fn new(raw: &str) -> Self {
        let mut name = raw.trim();
        // Salesforce custom field suffix, e.g. External_Id__c.
        if let Some(stripped) = name.strip_suffix("__c") {
            name = stripped;
        }
        let tokens = normalize_tokens(name);
        let compact = tokens.to_vec().join("");
        Self {
            tokens: tokens.into_iter().collect(),
            compact,
        }
    }
}

fn normalize_tokens(name: &str) -> Vec<String> {
    let spaced = split_camel(name);
    let mut out = Vec::new();
    for raw in spaced.split(|c: char| !c.is_ascii_alphanumeric()) {
        let lower = raw.to_ascii_lowercase();
        if lower.is_empty() {
            continue;
        }
        // Whole-word aliases that expand to multiple canonical tokens.
        let expanded: &[&str] = match lower.as_str() {
            "fname" => &["first", "name"],
            "lname" => &["last", "name"],
            "zip" | "zipcode" => &["postal"],
            "postalcode" => &["postal", "code"],
            "acct" => &["account"],
            "rev" => &["revenue"],
            "tel" | "telephone" => &["phone"],
            "web" | "url" | "uri" => &["website"],
            "employee" | "employees" | "headcount" | "staff" => &["employee"],
            "desc" => &["description"],
            _ => &[],
        };
        if !expanded.is_empty() {
            out.extend(expanded.iter().map(|s| s.to_string()));
            continue;
        }
        // Filler words add noise without distinguishing fields.
        if matches!(
            lower.as_str(),
            "of" | "the" | "a" | "an" | "number" | "num" | "no" | "count" | "total"
        ) {
            continue;
        }
        let singular = singularize(&lower);
        if !singular.is_empty() {
            out.push(singular);
        }
    }
    out.sort();
    out.dedup();
    out
}

fn singularize(word: &str) -> String {
    if word.len() > 3
        && word.ends_with('s')
        && !word.ends_with("ss")
        && !word.ends_with("us")
        && !word.ends_with("is")
    {
        word[..word.len() - 1].to_string()
    } else {
        word.to_string()
    }
}

fn split_camel(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::with_capacity(name.len() + 4);
    for (i, &c) in chars.iter().enumerate() {
        if i > 0 && c.is_ascii_uppercase() {
            let prev = chars[i - 1];
            let next_is_lower = chars.get(i + 1).is_some_and(|n| n.is_ascii_lowercase());
            if prev.is_ascii_lowercase()
                || prev.is_ascii_digit()
                || (prev.is_ascii_uppercase() && next_is_lower)
            {
                out.push(' ');
            }
        }
        out.push(c);
    }
    out
}

/// Normalized Levenshtein similarity (1.0 = identical, 0.0 = totally different).
fn similarity(a: &str, b: &str) -> f64 {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let max = a.len().max(b.len());
    if max == 0 {
        return 1.0;
    }
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        cur[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            cur[j + 1] = (prev[j + 1] + 1).min(cur[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    let distance = prev[b.len()];
    1.0 - distance as f64 / max as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn matches_snake_case_to_salesforce_camel_case() {
        let source = strings(&[
            "account_name",
            "billing_street",
            "billing_city",
            "billing_state",
            "billing_postal_code",
            "billing_country",
            "website_url",
            "phone_number",
            "industry",
            "annual_revenue",
            "number_of_employees",
            "description",
            "account_type",
        ]);
        let dest = strings(&[
            "Name",
            "BillingStreet",
            "BillingCity",
            "BillingState",
            "BillingPostalCode",
            "BillingCountry",
            "Website",
            "Phone",
            "Industry",
            "AnnualRevenue",
            "NumberOfEmployees",
            "Description",
            "Type",
        ]);
        let result = suggest(&source, &dest);
        let pairs: HashMap<&str, &str> = result
            .iter()
            .map(|p| (p.source_column.as_str(), p.destination_field.as_str()))
            .collect();
        assert_eq!(pairs.get("billing_street"), Some(&"BillingStreet"));
        assert_eq!(pairs.get("billing_postal_code"), Some(&"BillingPostalCode"));
        assert_eq!(pairs.get("website_url"), Some(&"Website"));
        assert_eq!(pairs.get("phone_number"), Some(&"Phone"));
        assert_eq!(pairs.get("number_of_employees"), Some(&"NumberOfEmployees"));
        assert_eq!(pairs.get("annual_revenue"), Some(&"AnnualRevenue"));
        assert_eq!(pairs.get("account_name"), Some(&"Name"));
        assert_eq!(pairs.get("account_type"), Some(&"Type"));
        assert_eq!(pairs.len(), 13);
        assert!(result.iter().all(|p| p.score >= 0.8));
    }

    #[test]
    fn custom_suffix_and_one_to_one() {
        let result = suggest(
            &strings(&["external_id"]),
            &strings(&["External_Id__c", "Id"]),
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].destination_field, "External_Id__c");
        assert_eq!(result[0].confidence, "high");
    }

    #[test]
    fn unrelated_names_do_not_match() {
        let result = suggest(
            &strings(&["created_at", "mystery_blob"]),
            &strings(&["Phone", "Website"]),
        );
        assert!(result.is_empty());
    }

    #[test]
    fn triple_mapping_attaches_raw_and_destination() {
        let raw = strings(&[
            "acct_name",
            "acct_type",
            "employee_count",
            "annual_rev",
            "street",
        ]);
        let model = strings(&[
            "account_name",
            "account_type",
            "number_of_employees",
            "annual_revenue",
            "billing_street",
            "account_key",
        ]);
        let dest = strings(&[
            "Name",
            "Type",
            "NumberOfEmployees",
            "AnnualRevenue",
            "BillingStreet",
        ]);
        let result = suggest_triple(&raw, &model, &dest);
        let by_model: HashMap<&str, &TripleSuggestion> = result
            .iter()
            .map(|t| (t.model_column.as_str(), t))
            .collect();
        assert_eq!(
            by_model["account_name"].raw_column.as_deref(),
            Some("acct_name")
        );
        assert_eq!(
            by_model["account_name"].destination_field.as_deref(),
            Some("Name")
        );
        assert_eq!(
            by_model["number_of_employees"].raw_column.as_deref(),
            Some("employee_count")
        );
        assert_eq!(
            by_model["number_of_employees"].destination_field.as_deref(),
            Some("NumberOfEmployees")
        );
        assert_eq!(
            by_model["billing_street"].raw_column.as_deref(),
            Some("street")
        );
        assert!(!by_model.contains_key("account_key"));
    }
}
