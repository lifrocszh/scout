use crate::url::normalize_escapes;

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RobotsPolicy {
    pub(crate) groups: Vec<RobotsGroup>,
    pub(crate) sitemaps: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RobotsGroup {
    pub(crate) agents: Vec<String>,
    pub(crate) rules: Vec<RobotsRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RobotsRule {
    pub(crate) allow: bool,
    pub(crate) path: String,
}

impl RobotsPolicy {
    /// Whether the rules for Scout's default user agent allow a URL's path and query.
    #[cfg(test)]
    pub(crate) fn allows(&self, path: &str) -> bool {
        self.allows_agent("Scout/0.1", path)
    }

    /// Whether the rules for this user agent allow a URL's path and query. The groups that name
    /// its product token apply; without one, those for `*` do.
    pub(crate) fn allows_agent(&self, user_agent: &str, path: &str) -> bool {
        // Only a rule can hold a wildcard, so these characters are literal here.
        let path = normalize_escapes(path)
            .replace('*', "%2A")
            .replace('$', "%24");
        let product = product_token(user_agent).to_ascii_lowercase();
        let names =
            |group: &RobotsGroup, name: &str| group.agents.iter().any(|agent| agent == name);
        let agent = if self.groups.iter().any(|group| names(group, &product)) {
            product.as_str()
        } else {
            "*"
        };
        self.groups
            .iter()
            .filter(|group| names(group, agent))
            .flat_map(|group| group.rules.iter())
            .filter(|rule| !rule.path.is_empty())
            .map(|rule| (normalize_escapes(&rule.path), rule.allow))
            .filter(|(pattern, _)| matches(pattern, &path))
            .max_by_key(|(pattern, allow)| (pattern.len(), *allow))
            .is_none_or(|(_, allow)| allow)
    }
}

/// The name that robots.txt groups use for a crawler, in any case: `Scout` for
/// `Scout/0.1 (+https://...)`.
pub(crate) fn product_token(user_agent: &str) -> &str {
    user_agent
        .trim_start()
        .split(|character: char| character == '/' || character.is_whitespace())
        .next()
        .unwrap_or_default()
}

/// Whether a robots pattern matches the start of `path`. `*` stands for any characters and a
/// final `$` for the end of the path (RFC 9309). Each part between wildcards takes its first
/// occurrence, which never rules out a later match, so there is nothing to backtrack.
fn matches(pattern: &str, path: &str) -> bool {
    let (pattern, to_end) = match pattern.strip_suffix('$') {
        Some(pattern) => (pattern, true),
        None => (pattern, false),
    };
    let pattern = pattern.replace('$', "%24");
    let Some((start, tail)) = pattern.split_once('*') else {
        return if to_end {
            path == pattern
        } else {
            path.starts_with(&pattern)
        };
    };
    let Some(mut rest) = path.strip_prefix(start) else {
        return false;
    };
    let (middle, last) = tail.rsplit_once('*').unwrap_or(("", tail));
    for part in middle.split('*') {
        let Some(at) = rest.find(part) else {
            return false;
        };
        rest = &rest[at + part.len()..];
    }
    if to_end {
        rest.ends_with(last)
    } else {
        rest.contains(last)
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse_robots;

    fn allows(rules: &str, path: &str) -> bool {
        parse_robots(format!("User-agent: *\n{rules}\n").as_bytes()).allows(path)
    }

    #[test]
    fn robots_wildcards_and_end_anchors_match() {
        for (rule, denied, allowed) in [
            ("/*", &["/", "/a"][..], &[][..]),
            (
                "/*/print$",
                &["/a/print", "/a/b/print"],
                &["/print", "/a/print/b", "/a/printer"],
            ),
            (
                "/*.html$",
                &["/b.html", "/a.html/b.html"],
                &["/b.html5", "/html"],
            ),
            ("*.pdf", &["/a.pdf", "/a.pdf/b"], &["/a.pd"]),
            ("/a*b*c", &["/abc", "/a1b2c3"], &["/acb", "/ab"]),
            ("/a$", &["/a"], &["/a/", "/ab"]),
            ("/a*$", &["/a", "/ab"], &["/b"]),
            ("/ab*b$", &["/abb", "/ab/b"], &["/ab"]),
            ("/a$b", &["/a$b"], &["/a", "/ab"]),
        ] {
            let rules = format!("Disallow: {rule}");
            for path in denied {
                assert!(!allows(&rules, path), "{rule} must match {path}");
            }
            for path in allowed {
                assert!(allows(&rules, path), "{rule} must not match {path}");
            }
        }
    }

    #[test]
    fn longest_robots_pattern_wins_and_allow_wins_ties() {
        let rules = "Disallow: /*.html\nAllow: /open/*.html\nDisallow: /same*\nAllow: /same$";
        assert!(!allows(rules, "/a.html"));
        assert!(allows(rules, "/open/a.html"));
        assert!(allows(rules, "/same"));
        assert!(!allows(rules, "/same/a"));
    }

    #[test]
    fn robots_wildcards_do_not_backtrack() {
        let rules = format!("Disallow: /{}b$", "*a".repeat(2_000));
        let started = std::time::Instant::now();
        assert!(allows(&rules, &format!("/{}", "a".repeat(8_000))));
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
    }

    #[test]
    fn robots_rules_cover_the_query() {
        for (rule, denied, allowed) in [
            ("/docs/?", "/docs/?x=1", "/docs/"),
            ("/search?q=", "/search?q=z", "/search?p=z"),
            ("/*?", "/a?b", "/a"),
            ("/a$", "/a", "/a?b"),
        ] {
            let rules = format!("Disallow: {rule}");
            assert!(!allows(&rules, denied), "{rule} must match {denied}");
            assert!(allows(&rules, allowed), "{rule} must not match {allowed}");
        }
    }

    #[test]
    fn robots_rules_match_every_spelling_of_a_path() {
        for (rule, path) in [
            ("/café", "/caf%C3%A9"),
            ("/caf%c3%a9", "/caf%C3%A9"),
            ("/private/", "/%70rivate/a"),
            ("/%70rivate/", "/private/a"),
            ("/a b", "/a%20b"),
            ("/a%2Ab", "/a*b"),
            ("/a$b", "/a%24b"),
        ] {
            assert!(
                !allows(&format!("Disallow: {rule}"), path),
                "{rule} must match {path}"
            );
        }
        // An escaped reserved character is not the same as the character itself.
        assert!(allows("Disallow: /a/b", "/a%2Fb"));
        assert!(allows("Disallow: /a%2Ab", "/axb"));
        // Both rules are the same length once normalized, so Allow wins.
        assert!(allows("Disallow: /caf%C3%A9\nAllow: /café", "/caf%C3%A9"));
    }
}
