//! The AOF manifest: which base and incremental files make up the log.
//!
//! Same text format as Redis/Valkey 7+, one file per line:
//!
//! ```text
//! file appendonly.aof.1.base.rdb seq 1 type b
//! file appendonly.aof.1.incr.aof seq 1 type i
//! ```

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The snapshot the log starts from (RDB or AOF format).
    Base,
    /// Left over from a previous rewrite; not loaded.
    History,
    /// Commands logged after the base, in sequence order.
    Incr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileInfo {
    pub name: String,
    pub seq: u64,
    pub kind: Kind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    pub base: Option<FileInfo>,
    pub history: Vec<FileInfo>,
    pub incrs: Vec<FileInfo>,
}

/// Splits a manifest line into tokens, honoring double-quoted tokens.
fn tokenize(line: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut chars = line.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        let mut token = String::new();
        if c == '"' {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') => break,
                    Some('\\') => token.push(chars.next().ok_or("unterminated escape")?),
                    Some(ch) => token.push(ch),
                    None => return Err("unterminated quote".into()),
                }
            }
        } else {
            while let Some(&ch) = chars.peek() {
                if ch.is_whitespace() {
                    break;
                }
                token.push(ch);
                chars.next();
            }
        }
        tokens.push(token);
    }
    Ok(tokens)
}

impl Manifest {
    pub fn parse(text: &str) -> Result<Manifest, String> {
        let mut manifest = Manifest::default();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let err = |msg: &str| format!("manifest line {}: {msg}", n + 1);
            let tokens = tokenize(line).map_err(|e| err(&e))?;
            if tokens.len() % 2 != 0 {
                return Err(err("expected key/value pairs"));
            }
            let (mut name, mut seq, mut kind) = (None, None, None);
            for pair in tokens.chunks_exact(2) {
                match pair[0].as_str() {
                    "file" => name = Some(pair[1].clone()),
                    "seq" => seq = Some(pair[1].parse::<u64>().map_err(|_| err("bad seq"))?),
                    "type" => {
                        kind = Some(match pair[1].as_str() {
                            "b" => Kind::Base,
                            "h" => Kind::History,
                            "i" => Kind::Incr,
                            _ => return Err(err("unknown file type")),
                        })
                    }
                    _ => {} // newer servers may add fields; ignore them
                }
            }
            let (Some(name), Some(seq), Some(kind)) = (name, seq, kind) else {
                return Err(err("missing file, seq or type"));
            };
            if name.contains(['/', '\\']) {
                return Err(err("file names must not contain paths"));
            }
            let info = FileInfo { name, seq, kind };
            match kind {
                Kind::Base if manifest.base.is_some() => return Err(err("more than one base")),
                Kind::Base => manifest.base = Some(info),
                Kind::History => manifest.history.push(info),
                Kind::Incr => {
                    if manifest
                        .incrs
                        .last()
                        .is_some_and(|last| last.seq >= info.seq)
                    {
                        return Err(err("incr files out of order"));
                    }
                    manifest.incrs.push(info);
                }
            }
        }
        if manifest.base.is_none() && manifest.incrs.is_empty() {
            return Err("manifest lists no files".into());
        }
        Ok(manifest)
    }

    pub fn render(&self) -> String {
        let line = |f: &FileInfo, t: char| format!("file {} seq {} type {t}\n", f.name, f.seq);
        let mut out = String::new();
        if let Some(base) = &self.base {
            out += &line(base, 'b');
        }
        for f in &self.history {
            out += &line(f, 'h');
        }
        for f in &self.incrs {
            out += &line(f, 'i');
        }
        out
    }

    pub fn next_incr_seq(&self) -> u64 {
        self.incrs.last().map_or(1, |f| f.seq + 1)
    }

    pub fn next_base_seq(&self) -> u64 {
        self.base.as_ref().map_or(1, |f| f.seq + 1)
    }

    /// Writes the manifest atomically (temp file, fsync, rename).
    pub fn persist(&self, path: &Path) -> io::Result<()> {
        let tmp = path.with_extension("manifest.tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(self.render().as_bytes())?;
        file.sync_all()?;
        fs::rename(&tmp, path)?;
        if let Some(dir) = path.parent() {
            // Make the rename itself durable; not all platforms allow this.
            if let Ok(d) = File::open(dir) {
                let _ = d.sync_all();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_renders_the_reference_format() {
        let text = "file appendonly.aof.2.base.rdb seq 2 type b\n\
                    file appendonly.aof.1.base.rdb seq 1 type h\n\
                    file appendonly.aof.3.incr.aof seq 3 type i\n\
                    file \"appendonly.aof.4.incr.aof\" seq 4 type i startoffset 0\n";
        let m = Manifest::parse(text).unwrap();
        assert_eq!(m.base.as_ref().unwrap().name, "appendonly.aof.2.base.rdb");
        assert_eq!(m.history.len(), 1);
        assert_eq!(m.incrs.iter().map(|f| f.seq).collect::<Vec<_>>(), [3, 4]);
        assert_eq!(m.next_incr_seq(), 5);
        assert_eq!(m.next_base_seq(), 3);
        assert_eq!(Manifest::parse(&m.render()).unwrap(), m);
    }

    #[test]
    fn rejects_bad_manifests() {
        for bad in [
            "",
            "file a seq 1",
            "file a seq x type i",
            "file a seq 1 type z",
            "file ../evil seq 1 type i",
            "file a seq 1 type b\nfile b seq 2 type b",
            "file a seq 2 type i\nfile b seq 1 type i",
            "file \"unterminated seq 1 type i",
        ] {
            assert!(Manifest::parse(bad).is_err(), "{bad:?}");
        }
    }
}
