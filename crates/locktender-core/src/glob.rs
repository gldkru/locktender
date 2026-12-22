//! Pure zero-dependency recursive glob matcher and pattern validator for
//! `fast_track_paths`, `global_trigger_paths`, `[scopes.*]`, and `[[queue.conflict_resolvers]]`.
//!
//! Supports:
//! - `**` matching zero or more path segments anywhere (`docs/**`, `**/*.proto`, `apps/**/gen/*.go`)
//! - `*` matching zero or more characters within a single path segment (`migrations/*.sql`, `apps/*/**`)
//! - `?` matching any single character within a path segment
//! - `[abc]`, `[a-z]`, `[!abc]` / `[^abc]` character classes within a path segment
//! - `\x` escaped literal metacharacters
//! - `.gitignore`-style basename convenience for bare `*.<ext>` patterns without `/` (`*.md`, `*.lock`)

/// Returns `true` if `path` matches at least one glob pattern in `patterns`.
pub fn path_matches_any(path: &str, patterns: &[String]) -> bool {
    let normalized = normalize_rel_path(path);
    patterns
        .iter()
        .any(|pat| glob_match(normalized, pat.trim()))
}

/// Validates a glob pattern for `locktender check-config` and startup config loading.
/// Rejects empty patterns, unsupported `{a,b}` brace expansion, unclosed `[...]` classes,
/// trailing unescaped `\`, and invalid intra-segment `**` (such as `foo**bar`).
pub fn validate_glob_pattern(pattern: &str) -> Result<(), String> {
    let trimmed = pattern.trim();
    if trimmed.is_empty() {
        return Err("glob pattern cannot be empty".into());
    }
    let normalized = normalize_rel_path(trimmed);
    if normalized.is_empty() {
        return Err(format!(
            "glob pattern `{pattern}` resolves to an empty relative path"
        ));
    }

    let mut chars = normalized.chars().peekable();
    let mut in_class = false;
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                if chars.next().is_none() {
                    return Err(format!(
                        "glob pattern `{pattern}` ends with an unescaped trailing `\\`"
                    ));
                }
            }
            '[' if !in_class => {
                in_class = true;
                if matches!(chars.peek(), Some('!' | '^')) {
                    chars.next();
                }
                if chars.peek() == Some(&']') {
                    return Err(format!(
                        "glob pattern `{pattern}` contains an empty character class `[]`"
                    ));
                }
            }
            ']' if in_class => {
                in_class = false;
            }
            '{' | '}' if !in_class => {
                return Err(format!(
                    "glob pattern `{pattern}` uses brace expansion `{{...}}`, which is not supported; list separate patterns in the array instead"
                ));
            }
            _ => {}
        }
    }
    if in_class {
        return Err(format!(
            "glob pattern `{pattern}` has an unclosed `[` character class"
        ));
    }

    for seg in normalized.split('/').filter(|s| !s.is_empty()) {
        if seg != "**" && contains_unescaped_double_star(seg) {
            return Err(format!(
                "glob pattern `{pattern}` uses `**` inside segment `{seg}`; use `**` as its own `/`-delimited segment (e.g. `dir/**/file` or `*` within a segment)"
            ));
        }
    }

    Ok(())
}

fn contains_unescaped_double_star(seg: &str) -> bool {
    let bytes = seg.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            return true;
        }
        i += 1;
    }
    false
}

fn normalize_rel_path(raw: &str) -> &str {
    let mut s = raw.trim();
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    s = s.trim_start_matches('/');
    s.trim_end_matches('/')
}

pub fn glob_match(path: &str, pattern: &str) -> bool {
    let raw_pat = pattern.trim();
    let dir_prefix = raw_pat.ends_with('/');
    let norm_pat = normalize_rel_path(raw_pat);
    if norm_pat.is_empty() {
        return false;
    }
    let norm_path = normalize_rel_path(path);
    if norm_pat == "**" {
        return !norm_path.is_empty();
    }

    // Backwards-compatible `.gitignore`-style shorthand: a bare `*.<ext>` pattern without `/`
    // (such as `*.md` in `fast_track_paths = ["docs/**", "*.md"]`) matches the file basename at any depth.
    if !dir_prefix && !norm_pat.contains('/') && norm_pat.starts_with("*.") {
        let basename = norm_path.rsplit('/').next().unwrap_or(norm_path);
        return !basename.is_empty() && segment_match(basename, norm_pat);
    }

    let path_segs: Vec<&str> = if norm_path.is_empty() {
        Vec::new()
    } else {
        norm_path.split('/').filter(|s| !s.is_empty()).collect()
    };
    let mut pat_segs: Vec<&str> = norm_pat.split('/').filter(|s| !s.is_empty()).collect();
    if dir_prefix && pat_segs.last() != Some(&"**") {
        pat_segs.push("**");
    }

    if path_segs.is_empty() {
        return false;
    }
    if dir_prefix && path_segs.len() < pat_segs.len() {
        return false;
    }

    // Segment-level DP: `dp[j]` = whether `pat_segs[0..j]` matches `path_segs[0..i]`.
    let m = pat_segs.len();
    let mut dp = vec![false; m + 1];
    dp[0] = true;
    for j in 0..m {
        if pat_segs[j] == "**" {
            dp[j + 1] = dp[j];
        } else {
            break;
        }
    }

    for &p_seg in &path_segs {
        let mut next = vec![false; m + 1];
        for j in 0..m {
            if pat_segs[j] == "**" {
                // `**` matches >=1 segments (`dp[j + 1]`) OR 0 segments (`next[j]`).
                next[j + 1] = dp[j + 1] || next[j];
            } else if dp[j] && segment_match(p_seg, pat_segs[j]) {
                next[j + 1] = true;
            }
        }
        // Propagate trailing/intermediate `**` matching 0 segments after advancing a segment.
        for j in 0..m {
            if pat_segs[j] == "**" && next[j] {
                next[j + 1] = true;
            }
        }
        dp = next;
    }

    dp[m]
}

#[derive(Debug, Clone)]
enum SegToken {
    Star,
    AnyChar,
    Literal(char),
    CharClass {
        negated: bool,
        singles: Vec<char>,
        ranges: Vec<(char, char)>,
    },
}

fn tokenize_segment(pat: &str) -> Option<Vec<SegToken>> {
    let chars: Vec<char> = pat.chars().collect();
    let mut tokens = Vec::with_capacity(chars.len());
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '\\' => {
                i += 1;
                let ch = *chars.get(i)?;
                tokens.push(SegToken::Literal(ch));
                i += 1;
            }
            '*' => {
                if !matches!(tokens.last(), Some(SegToken::Star)) {
                    tokens.push(SegToken::Star);
                }
                i += 1;
            }
            '?' => {
                tokens.push(SegToken::AnyChar);
                i += 1;
            }
            '[' => {
                i += 1;
                let mut negated = false;
                if i < chars.len() && matches!(chars[i], '!' | '^') {
                    negated = true;
                    i += 1;
                }
                if chars.get(i) == Some(&']') {
                    // Reject empty character class `[]` consistently with `validate_glob_pattern`.
                    return None;
                }
                let mut singles = Vec::new();
                let mut ranges = Vec::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == ']' && (!singles.is_empty() || !ranges.is_empty()) {
                        closed = true;
                        i += 1;
                        break;
                    }
                    let start = if chars[i] == '\\' {
                        i += 1;
                        *chars.get(i)?
                    } else {
                        chars[i]
                    };
                    if i + 2 < chars.len() && chars[i + 1] == '-' && chars[i + 2] != ']' {
                        let end = if chars[i + 2] == '\\' {
                            i += 3;
                            *chars.get(i)?
                        } else {
                            i += 2;
                            chars[i]
                        };
                        ranges.push((start, end));
                    } else {
                        singles.push(start);
                    }
                    i += 1;
                }
                if !closed {
                    return None;
                }
                tokens.push(SegToken::CharClass {
                    negated,
                    singles,
                    ranges,
                });
            }
            ch => {
                tokens.push(SegToken::Literal(ch));
                i += 1;
            }
        }
    }
    Some(tokens)
}

fn segment_match(seg: &str, pat: &str) -> bool {
    if pat == "*" {
        return true;
    }
    let Some(tokens) = tokenize_segment(pat) else {
        return seg == pat;
    };
    let chars: Vec<char> = seg.chars().collect();
    let m = tokens.len();
    let mut dp = vec![false; m + 1];
    dp[0] = true;
    for j in 0..m {
        if matches!(tokens[j], SegToken::Star) {
            dp[j + 1] = dp[j];
        } else {
            break;
        }
    }

    for &ch in &chars {
        let mut next = vec![false; m + 1];
        for j in 0..m {
            match &tokens[j] {
                SegToken::Star => {
                    next[j + 1] = dp[j + 1] || next[j];
                }
                SegToken::AnyChar => {
                    if dp[j] {
                        next[j + 1] = true;
                    }
                }
                SegToken::Literal(lit) => {
                    if dp[j] && ch == *lit {
                        next[j + 1] = true;
                    }
                }
                SegToken::CharClass {
                    negated,
                    singles,
                    ranges,
                } => {
                    if dp[j] {
                        let in_set = singles.contains(&ch)
                            || ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi);
                        if in_set != *negated {
                            next[j + 1] = true;
                        }
                    }
                }
            }
        }
        for j in 0..m {
            if matches!(tokens[j], SegToken::Star) && next[j] {
                next[j + 1] = true;
            }
        }
        dp = next;
    }

    dp[m]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matcher_covers_docs_extensions_and_locks() {
        let fast = vec!["docs/**".into(), "*.md".into(), ".agents/**".into()];
        assert!(path_matches_any("docs/rfc/0001.txt", &fast));
        assert!(path_matches_any("README.md", &fast));
        assert!(path_matches_any("crates/locktender-core/NOTES.md", &fast));
        assert!(!path_matches_any(
            "crates/locktender-core/src/lib.rs",
            &fast
        ));

        let global = vec!["Cargo.lock".into(), "migrations/**".into()];
        assert!(path_matches_any("Cargo.lock", &global));
        assert!(path_matches_any("migrations/2026_init.sql", &global));
        assert!(!path_matches_any("src/Cargo.lock.bak", &global));
    }

    #[test]
    fn glob_matcher_handles_recursive_double_star_mid_segment_wildcards_and_classes() {
        let proto_and_sql = vec![
            "**/*.proto".into(),
            "**/*.gen.go".into(),
            "migrations/*.sql".into(),
            "apps/*/src/**".into(),
            "services/svc-[0-9]/cmd/*.go".into(),
        ];

        // `**/*.proto` and `**/*.gen.go` at root and arbitrary depth:
        assert!(path_matches_any("api.proto", &proto_and_sql));
        assert!(path_matches_any("proto/v1/user.proto", &proto_and_sql));
        assert!(path_matches_any("pkg/db/models.gen.go", &proto_and_sql));
        assert!(!path_matches_any("pkg/db/models.go", &proto_and_sql));

        // `migrations/*.sql` matches direct child only, not nested subdirectory:
        assert!(path_matches_any("migrations/001_init.sql", &proto_and_sql));
        assert!(!path_matches_any(
            "migrations/archive/001_init.sql",
            &proto_and_sql
        ));

        // `apps/*/src/**` matches arbitrary app directory + nested `src` tree:
        assert!(path_matches_any("apps/web/src/index.tsx", &proto_and_sql));
        assert!(path_matches_any(
            "apps/admin/src/components/Table.tsx",
            &proto_and_sql
        ));
        assert!(!path_matches_any("apps/web/package.json", &proto_and_sql));

        // Character classes:
        assert!(path_matches_any(
            "services/svc-3/cmd/main.go",
            &proto_and_sql
        ));
        assert!(!path_matches_any(
            "services/svc-a/cmd/main.go",
            &proto_and_sql
        ));
    }

    #[test]
    fn glob_validator_rejects_unsupported_braces_inline_double_star_and_broken_classes() {
        assert!(validate_glob_pattern("**/*.proto").is_ok());
        assert!(validate_glob_pattern("apps/*/src/**").is_ok());
        assert!(validate_glob_pattern("migrations/[0-9]*.sql").is_ok());
        assert!(validate_glob_pattern("docs/").is_ok());

        // Trailing-slash directory patterns (`docs/`, `apps/*/`) match files inside that directory:
        assert!(glob_match("docs/a.md", "docs/"));
        assert!(glob_match("docs/nested/b.md", "docs/"));
        assert!(!glob_match("docs", "docs/"));
        assert!(!glob_match("docs_extra/a.md", "docs/"));
        assert!(glob_match("apps/web/src/index.ts", "apps/*/"));
        assert!(glob_match("README.md", "*"));
        assert!(!glob_match("docs/README.md", "*"));

        assert!(validate_glob_pattern("").is_err());
        assert!(validate_glob_pattern("apps/{web,admin}/**").is_err());
        assert!(validate_glob_pattern("apps/foo**bar/src").is_err());
        assert!(validate_glob_pattern("migrations/[0-9.sql").is_err());
        assert!(validate_glob_pattern("docs/trailing\\").is_err());
    }
}
