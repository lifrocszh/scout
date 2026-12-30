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
    pub(crate) fn allows(&self, path: &str) -> bool {
        let has_specific_group = self
            .groups
            .iter()
            .any(|group| group.agents.iter().any(|agent| agent == "scout"));
        let mut rules = self
            .groups
            .iter()
            .filter(|group| {
                group.agents.iter().any(|agent| {
                    if has_specific_group {
                        agent == "scout"
                    } else {
                        agent == "*"
                    }
                })
            })
            .flat_map(|group| group.rules.iter())
            .filter(|rule| !rule.path.is_empty() && matches(&rule.path, path))
            .collect::<Vec<_>>();
        rules.sort_by(|left, right| {
            right
                .path
                .len()
                .cmp(&left.path.len())
                .then_with(|| right.allow.cmp(&left.allow))
        });
        rules.first().map(|rule| rule.allow).unwrap_or(true)
    }
}

/// Whether a robots pattern matches the start of `path`. `*` stands for any characters and a
/// final `$` for the end of the path (RFC 9309). Each part between wildcards takes its first
/// occurrence, which never rules out a later match, so there is nothing to backtrack.
fn matches(pattern: &str, path: &str) -> bool {
    let (pattern, to_end) = match pattern.strip_suffix('$') {
        Some(pattern) => (pattern, true),
        None => (pattern, false),
    };
    let Some((start, tail)) = pattern.split_once('*') else {
        return if to_end {
            path == pattern
        } else {
            path.starts_with(pattern)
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
}
