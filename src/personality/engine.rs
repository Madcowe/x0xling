//! Personality engine: template selection + Markov embellishment.
//!
//! Templates are parsed from `[category]` sections separated by `---`.
//! Generation picks a template (weighted against recent use), substitutes
//! `{placeholders}`, and with 30% probability appends a bigram-chain
//! clause so repeated categories still feel alive.

use std::collections::{HashMap, VecDeque};

use rand::distr::weighted::WeightedIndex;
use rand::prelude::*;
use rand::rngs::StdRng;

pub const EMBELLISH_PROBABILITY: f64 = 0.30;
pub const RECENT_WINDOW: usize = 10;

#[derive(Debug, Clone)]
pub struct PersonalityEngine {
    templates: HashMap<String, Vec<String>>,
    bigrams: HashMap<String, Vec<String>>,
    recent: HashMap<String, VecDeque<usize>>,
    rng: StdRng,
}

impl PersonalityEngine {
    pub fn new(corpus_text: &str) -> Self {
        Self::with_seed(corpus_text, rand::random())
    }

    pub fn with_seed(corpus_text: &str, seed: u64) -> Self {
        let templates = parse_corpus(corpus_text);
        let bigrams = build_bigrams(&templates);
        Self {
            templates,
            bigrams,
            recent: HashMap::new(),
            rng: StdRng::seed_from_u64(seed),
        }
    }

    pub fn categories(&self) -> impl Iterator<Item = &String> {
        self.templates.keys()
    }

    pub fn has_category(&self, category: &str) -> bool {
        self.templates.contains_key(category)
    }

    pub fn template_count(&self, category: &str) -> usize {
        self.templates.get(category).map(Vec::len).unwrap_or(0)
    }

    /// Generate one line from `category` with `{placeholder}` substitution.
    ///
    /// Returns an empty string only when the category is unknown or empty.
    pub fn generate(&mut self, category: &str, vars: &HashMap<&str, &str>) -> String {
        let list_len = match self.templates.get(category) {
            Some(list) if !list.is_empty() => list.len(),
            _ => return String::new(),
        };
        let index = self.pick_template(category, list_len);
        self.remember(category, index);

        let mut text = substitute(&self.templates[category][index], vars);
        if self.rng.random_bool(EMBELLISH_PROBABILITY) {
            let clause = self.embellish(&text);
            if !clause.is_empty() {
                text.push(' ');
                text.push_str(&clause);
            }
        }
        text
    }

    /// Pick a template index; recently used indices get 0.1x weight.
    fn pick_template(&mut self, category: &str, len: usize) -> usize {
        let recent = self.recent.get(category);
        let weights: Vec<f64> = (0..len)
            .map(|i| {
                if recent.is_some_and(|r| r.contains(&i)) {
                    0.1
                } else {
                    1.0
                }
            })
            .collect();
        match WeightedIndex::new(&weights) {
            Ok(dist) => dist.sample(&mut self.rng),
            Err(_) => self.rng.random_range(0..len),
        }
    }

    fn remember(&mut self, category: &str, index: usize) {
        let recent = self.recent.entry(category.to_string()).or_default();
        recent.push_back(index);
        while recent.len() > RECENT_WINDOW {
            recent.pop_front();
        }
    }

    /// Follow the bigram chain for 5-12 words seeded from the template.
    fn embellish(&mut self, template_text: &str) -> String {
        let seed_words: Vec<&str> = template_text
            .split_whitespace()
            .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric()))
            .filter(|w| self.bigrams.contains_key(*w))
            .collect();
        let Some(seed) = seed_words.choose(&mut self.rng) else {
            return String::new();
        };
        let target = self.rng.random_range(5..=12);
        let mut words = Vec::with_capacity(target);
        let mut current = (*seed).to_string();
        for _ in 0..target {
            let Some(next) = self.bigrams.get(&current) else {
                break;
            };
            let Some(word) = next.choose(&mut self.rng) else {
                break;
            };
            let ends_sentence = word.ends_with(['.', '!', '?']);
            current = word.clone();
            words.push(current.clone());
            if ends_sentence {
                break;
            }
        }
        // The chain can stop on step count or a dead-end bigram; drop
        // dangling words so the clause never trails off mid-sentence.
        while let Some(last) = words.last() {
            if last.ends_with(['.', '!', '?']) {
                break;
            }
            words.pop();
        }
        let clause = words.join(" ");
        if clause.is_empty() {
            return clause;
        }
        let mut chars = clause.chars();
        match chars.next() {
            Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
            None => clause,
        }
    }
}

/// Parse `[category]` sections separated by `---` lines.
pub fn parse_corpus(corpus_text: &str) -> HashMap<String, Vec<String>> {
    let mut templates: HashMap<String, Vec<String>> = HashMap::new();
    let mut current: Option<String> = None;
    for raw in corpus_text.lines() {
        let line = raw.trim();
        if line.is_empty() || line == "---" {
            continue;
        }
        if let Some(category) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            let category = category.trim().to_string();
            current = Some(category.clone());
            templates.entry(category).or_default();
            continue;
        }
        if let Some(category) = &current {
            templates
                .entry(category.clone())
                .or_default()
                .push(line.to_string());
        }
    }
    templates
}

/// Build word → possible-next-words across every template.
pub fn build_bigrams(templates: &HashMap<String, Vec<String>>) -> HashMap<String, Vec<String>> {
    let mut bigrams: HashMap<String, Vec<String>> = HashMap::new();
    for lines in templates.values() {
        for line in lines {
            // Drop placeholder tokens entirely: the Markov chain must never
            // emit a raw `{os}` into a category that doesn't define it.
            let words: Vec<&str> = line
                .split_whitespace()
                .filter(|word| !word.contains('{') && !word.contains('}'))
                .collect();
            for pair in words.windows(2) {
                bigrams
                    .entry(pair[0].to_string())
                    .or_default()
                    .push(pair[1].to_string());
            }
        }
    }
    bigrams
}

/// Replace `{key}` occurrences from `vars`; unknown placeholders stay intact.
pub fn substitute(template: &str, vars: &HashMap<&str, &str>) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let Some(close_rel) = rest[open..].find('}') else {
            out.push_str(&rest[open..]);
            return out;
        };
        let close = open + close_rel;
        let key = &rest[open + 1..close];
        match vars.get(key) {
            Some(value) => out.push_str(value),
            None => out.push_str(&rest[open..=close]),
        }
        rest = &rest[close + 1..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINI: &str = "[greetings]\nhi {name}!! welcome to {os}\nhello {name}\n---\n[wonder]\n{os} has {cpu_count} brains\n---";

    #[test]
    fn parses_categories() {
        let parsed = parse_corpus(MINI);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed["greetings"].len(), 2);
        assert_eq!(parsed["wonder"].len(), 1);
    }

    #[test]
    fn substitutes_known_and_keeps_unknown() {
        let mut vars = HashMap::new();
        vars.insert("name", "sam");
        assert_eq!(
            substitute("hi {name}, {missing}", &vars),
            "hi sam, {missing}"
        );
    }

    #[test]
    fn builds_bigrams() {
        let parsed = parse_corpus(MINI);
        let bigrams = build_bigrams(&parsed);
        // Placeholder tokens are excluded so the Markov chain can't leak
        // raw `{name}`/`{os}` into unrelated categories.
        assert!(!bigrams.contains_key("{name}!!"));
        assert!(bigrams.contains_key("welcome"));
    }

    #[test]
    fn generates_from_real_corpus() {
        let corpus = crate::personality::corpus::CORPUS;
        let mut engine = PersonalityEngine::with_seed(corpus, 42);
        let mut vars = HashMap::new();
        vars.insert("os", "linux");
        vars.insert("ram_gb", "32");
        vars.insert("cpu_count", "8");
        vars.insert("uptime", "3.5");
        vars.insert("time", "3:14am");
        vars.insert("hostname", "box");
        vars.insert("peer_name", "sam");
        vars.insert("snack", "quantum spaghetti");
        vars.insert("msg", "hello");
        vars.insert("bait", "electrons");
        vars.insert("address", "abc123");
        vars.insert("jobbie_count", "7");
        vars.insert("attention_pct", "42");
        for category in [
            "greetings",
            "farewells",
            "wonder",
            "chat_replies",
            "snack_reactions",
            "digestion_tales",
            "jobbie_celebrations",
            "lure_reactions",
            "bored_musings",
            "recovery",
            "attention_warnings",
        ] {
            let line = engine.generate(category, &vars);
            assert!(!line.is_empty(), "category {category} empty");
        }
    }

    #[test]
    fn avoids_immediate_repeats_when_alternatives_exist() {
        let corpus = "[c]\nalpha {n}\nbravo {n}\ncharlie {n}\ndelta {n}\necho {n}\n---";
        let mut engine = PersonalityEngine::with_seed(corpus, 3);
        let mut vars = HashMap::new();
        vars.insert("n", "1");
        let mut seen = Vec::new();
        for _ in 0..5 {
            seen.push(engine.generate("c", &vars));
        }
        let unique: std::collections::HashSet<_> = seen.iter().collect();
        assert!(unique.len() >= 4, "too many repeats: {seen:?}");
    }

    #[test]
    fn embellish_drops_words_that_never_reach_a_sentence_end() {
        // Chain dead-ends after "delta" with no terminal punctuation.
        let corpus = "[c]\nalpha bravo charlie delta\n---";
        let mut engine = PersonalityEngine::with_seed(corpus, 1);
        assert_eq!(engine.embellish("alpha"), "");
    }

    #[test]
    fn embellish_keeps_clause_ending_at_sentence_end() {
        let corpus = "[c]\nalpha bravo. charlie delta\n---";
        let mut engine = PersonalityEngine::with_seed(corpus, 1);
        let clause = engine.embellish("alpha");
        assert!(clause.ends_with('.'), "clause was {clause:?}");
    }
}
