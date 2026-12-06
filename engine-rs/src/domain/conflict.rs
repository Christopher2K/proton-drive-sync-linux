//! F7 keep-both conflict naming: `name (conflict YYYY-MM-DD HHmm).ext`.
//!
//! The stamp is UTC. Local wall-clock time repeats during a DST fold and can
//! jump backwards when the system clock is corrected; UTC keeps generated
//! names stable for a given instant. Existing local-time conflict copies are
//! ordinary files, so dedup only checks whether a candidate name is taken and
//! both naming eras coexist without parsing.

use chrono::{DateTime, Utc};

/// Builds the conflict-copy name for `name` at `at`.
///
/// The extension (everything after the last dot) is preserved. Dotfiles and
/// extension-less names get the suffix appended whole, so `.env` and `README`
/// become `.env (conflict …)` and `README (conflict …)`. A trailing dot is an
/// extension boundary (matching the current Go engine), and the suffix never
/// normalizes Unicode or introduces a path separator.
pub fn name(name: &str, at: DateTime<Utc>) -> String {
    let stamp = at.format("%Y-%m-%d %H%M");
    match name.rfind('.') {
        Some(i) if i > 0 => format!("{} (conflict {stamp}).{}", &name[..i], &name[i + 1..]),
        _ => format!("{name} (conflict {stamp})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 23, 14, 5, 0).unwrap()
    }

    #[test]
    fn plain_file() {
        assert_eq!(
            name("report.pdf", at()),
            "report (conflict 2026-10-23 1405).pdf"
        );
    }

    #[test]
    fn no_extension() {
        assert_eq!(name("README", at()), "README (conflict 2026-10-23 1405)");
    }

    #[test]
    fn dotfile_has_no_extension() {
        assert_eq!(name(".env", at()), ".env (conflict 2026-10-23 1405)");
    }

    #[test]
    fn multi_dot_keeps_last_extension() {
        assert_eq!(
            name("archive.tar.gz", at()),
            "archive.tar (conflict 2026-10-23 1405).gz"
        );
    }

    #[test]
    fn zero_padded_minutes() {
        let tm = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 0).unwrap();
        assert_eq!(name("a.txt", tm), "a (conflict 2026-01-02 0304).txt");
    }

    #[test]
    fn dst_fold_instants_get_distinct_utc_names() {
        // US Eastern fall-back 2026-11-01: the local wall clock repeats, but
        // the UTC instants (and therefore names) stay distinct.
        let first = Utc.with_ymd_and_hms(2026, 11, 1, 5, 30, 0).unwrap();
        let second = Utc.with_ymd_and_hms(2026, 11, 1, 6, 30, 0).unwrap();
        let a = name("a.txt", first);
        let b = name("a.txt", second);
        assert_eq!(a, "a (conflict 2026-11-01 0530).txt");
        assert_eq!(b, "a (conflict 2026-11-01 0630).txt");
        assert_ne!(a, b);
    }

    #[test]
    fn odd_but_legal_names_keep_a_valid_extension() {
        let cases = [
            ("café.txt", ".txt"),
            ("cafe\u{0301}.txt", ".txt"),
            ("rocket \u{1f680}.txt", ".txt"),
            ("with space.txt", ".txt"),
            ("it's \"quoted\".txt", ".txt"),
            ("line\nbreak.txt", ".txt"),
            ("trailing dot.", "."),
            ("~leading.txt", ".txt"),
        ];
        for (original, ext) in cases {
            let conflict = name(original, at());
            assert_ne!(conflict, original);
            assert!(!conflict.contains('/'));
            assert!(
                conflict.ends_with(ext),
                "extension {ext:?} must survive for {original:?}: {conflict:?}"
            );
        }
        assert_eq!(
            name("trailing space ", at()),
            "trailing space  (conflict 2026-10-23 1405)"
        );
    }
}
