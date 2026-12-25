//! ACL users: who may connect, and which commands, keys and channels each
//! user may use.
//!
//! A [`User`] is a name with its current [`Rules`]. Connections hold the
//! `Arc<User>` they authenticated as, so a change (`ACL SETUSER`, `ACL
//! LOAD`) applies to them from their next command on. A user who may do
//! everything (the default user, unless restricted) is marked
//! `unrestricted`, which is all most commands look at.
//!
//! The rule language, its canonical text and its errors are the reference
//! server's, so its `user` lines and ACL files load as they are.
//! Commands it has and NameoKV doesn't may be named in rules; they are
//! kept and allow nothing.
//!
//! The `ACL` command and the checks on commands are in `cmd/acl.rs`.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use crate::cmd;
use crate::glob::glob_match;

/// Permission to read the values of the keys a pattern matches.
pub const READ: u8 = 1;
/// Permission to change them.
pub const WRITE: u8 = 2;

/// The name of the user connections start as.
pub const DEFAULT_USER: &[u8] = b"default";

/// Similar denials within this time are one `ACL LOG` entry.
const LOG_GROUPING_MS: u64 = 60_000;

/// A set of commands, keys and channels. A user has one of its own (the
/// root) and any number of further ones; a command is allowed if one of
/// them allows all of it.
#[derive(Clone, Debug, PartialEq)]
pub struct Selector {
    all_commands: bool,
    pub all_keys: bool,
    pub all_channels: bool,
    /// A bit per command and subcommand (statistics slot).
    commands: Vec<u64>,
    /// Commands allowed only with one of these first arguments
    /// (`+select|0`).
    first_args: BTreeMap<usize, Vec<Vec<u8>>>,
    /// Permissions and pattern.
    keys: Vec<(u8, Vec<u8>)>,
    channels: Vec<Vec<u8>>,
    /// The command rules as given, without those later ones replace.
    rules: Vec<(bool, String)>,
}

/// Why a rule was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BadRule {
    UnknownCommand,
    Syntax,
    KeyAfterAll,
    ChannelAfterAll,
    NoSuchPassword,
    BadHash,
    FirstArgOfSubcommand,
}

impl std::fmt::Display for BadRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            BadRule::UnknownCommand => "Unknown command or category name in ACL",
            BadRule::Syntax => "Syntax error",
            BadRule::KeyAfterAll => {
                "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and \
                 does not have any effect. Try 'resetkeys' to start with an empty list of patterns"
            }
            BadRule::ChannelAfterAll => {
                "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid \
                 and does not have any effect. Try 'resetchannels' to start with an empty list \
                 of channels"
            }
            BadRule::NoSuchPassword => {
                "The password you are trying to remove from the user does not exist"
            }
            BadRule::BadHash => {
                "The password hash must be exactly 64 characters and contain only lowercase \
                 hexadecimal characters"
            }
            BadRule::FirstArgOfSubcommand => "Allowing first-arg of a subcommand is not supported",
        })
    }
}

fn has_spaces(s: &[u8]) -> bool {
    s.iter()
        .any(|b| b.is_ascii_whitespace() || *b == 0x0b || *b == 0)
}

impl Selector {
    fn new(all_channels: bool) -> Selector {
        Selector {
            all_commands: false,
            all_keys: false,
            all_channels,
            commands: vec![0; cmd::stat_slots().div_ceil(64)],
            first_args: BTreeMap::new(),
            keys: Vec::new(),
            channels: Vec::new(),
            rules: vec![(false, "@all".into())],
        }
    }

    /// Whether the command (or subcommand) in `slot` may run with these
    /// arguments, as far as its name goes.
    pub fn allows_command(&self, slot: usize, a: &[Vec<u8>]) -> bool {
        if self.all_commands || self.commands[slot / 64] & (1 << (slot % 64)) != 0 {
            return true;
        }
        match (self.first_args.get(&slot), a.get(1)) {
            (Some(allowed), Some(arg)) => allowed.iter().any(|x| x.eq_ignore_ascii_case(arg)),
            _ => false,
        }
    }

    /// Whether `key` may be used for `access` ([`READ`], [`WRITE`], both,
    /// or 0 for commands that only look at whether or how it exists).
    pub fn allows_key(&self, key: &[u8], access: u8) -> bool {
        self.all_keys
            || self
                .keys
                .iter()
                .any(|(perm, p)| perm & access == access && glob_match(p, key))
    }

    /// Whether a channel may be used; a subscription pattern
    /// (`PSUBSCRIBE`) must be one of the user's patterns itself.
    pub fn allows_channel(&self, channel: &[u8], is_pattern: bool) -> bool {
        self.all_channels
            || self.channels.iter().any(|p| {
                if is_pattern {
                    p == channel
                } else {
                    glob_match(p, channel)
                }
            })
    }

    /// Whether every key may be read, by one rule.
    pub fn reads_all_keys(&self) -> bool {
        self.all_keys
            || self
                .keys
                .iter()
                .any(|(perm, p)| perm & READ != 0 && p == b"*")
    }

    fn unrestricted(&self) -> bool {
        self.all_commands && self.all_keys && self.all_channels
    }

    fn set_bits(&mut self, slots: impl Iterator<Item = usize>, allow: bool) {
        for s in slots {
            if allow {
                self.commands[s / 64] |= 1 << (s % 64);
            } else {
                self.commands[s / 64] &= !(1 << (s % 64));
                self.all_commands = false;
            }
            self.first_args.remove(&s);
        }
    }

    fn set_all_commands(&mut self, allow: bool) {
        self.commands.fill(if allow { u64::MAX } else { 0 });
        self.all_commands = allow;
        self.first_args.clear();
        self.rules = vec![(allow, "@all".into())];
    }

    /// Adds a rule to the text, dropping the ones it replaces: the same
    /// name, and for a container command its subcommands.
    fn note_rule(&mut self, allow: bool, rule: String) {
        self.rules.retain(|(_, old)| {
            !old.strip_prefix(rule.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('|'))
        });
        self.rules.push((allow, rule));
    }

    fn command_rule(&mut self, allow: bool, name: &[u8]) -> Result<(), BadRule> {
        let name = String::from_utf8_lossy(name).to_ascii_lowercase();
        if let Some(category) = name.strip_prefix('@') {
            if category == "all" {
                self.set_all_commands(allow);
                return Ok(());
            }
            let slots = cmd::slots_in_category(category).ok_or(BadRule::UnknownCommand)?;
            self.set_bits(slots.into_iter(), allow);
            self.note_rule(allow, name);
            return Ok(());
        }
        if let Some(slots) = cmd::slots_of(&name) {
            self.set_bits(slots, allow);
            self.note_rule(allow, name);
            return Ok(());
        }
        // Known to the reference server only: kept, without effect here.
        if cmd::is_absent(&name) {
            self.note_rule(allow, name);
            return Ok(());
        }
        // `+select|0`: a command that has no subcommands, allowed with
        // this first argument only.
        let (left, arg) = match name.rsplit_once('|') {
            Some(parts) if allow => parts,
            _ => return Err(BadRule::UnknownCommand),
        };
        if arg.is_empty() {
            return Err(BadRule::Syntax);
        }
        if cmd::is_absent(left) {
            self.note_rule(allow, name);
            return Ok(());
        }
        let mut slots = cmd::slots_of(left).ok_or(BadRule::UnknownCommand)?;
        if left.contains('|') {
            return Err(BadRule::FirstArgOfSubcommand);
        }
        if slots.len() != 1 {
            return Err(BadRule::UnknownCommand);
        }
        let args = self
            .first_args
            .entry(slots.next().expect("one slot"))
            .or_default();
        if !args.iter().any(|a| a == arg.as_bytes()) {
            args.push(arg.as_bytes().to_vec());
        }
        self.note_rule(allow, name);
        Ok(())
    }

    /// Applies one rule about commands, keys or channels.
    fn apply(&mut self, op: &[u8]) -> Result<(), BadRule> {
        match op.to_ascii_lowercase().as_slice() {
            b"allkeys" | b"~*" => {
                self.all_keys = true;
                self.keys.clear();
                return Ok(());
            }
            b"resetkeys" => {
                self.all_keys = false;
                self.keys.clear();
                return Ok(());
            }
            b"allchannels" | b"&*" => {
                self.all_channels = true;
                self.channels.clear();
                return Ok(());
            }
            b"resetchannels" => {
                self.all_channels = false;
                self.channels.clear();
                return Ok(());
            }
            b"allcommands" => {
                self.set_all_commands(true);
                return Ok(());
            }
            b"nocommands" => {
                self.set_all_commands(false);
                return Ok(());
            }
            _ => {}
        }
        match op[0] {
            b'~' | b'%' => {
                if self.all_keys {
                    return Err(BadRule::KeyAfterAll);
                }
                let (perm, pattern) = if op[0] == b'~' {
                    (READ | WRITE, &op[1..])
                } else {
                    let at = op.iter().position(|&b| b == b'~').ok_or(BadRule::Syntax)?;
                    let mut perm = 0;
                    for c in &op[1..at] {
                        let bit = match c.to_ascii_uppercase() {
                            b'R' => READ,
                            b'W' => WRITE,
                            _ => return Err(BadRule::Syntax),
                        };
                        if perm & bit != 0 {
                            return Err(BadRule::Syntax);
                        }
                        perm |= bit;
                    }
                    if perm == 0 {
                        return Err(BadRule::Syntax);
                    }
                    (perm, &op[at + 1..])
                };
                if has_spaces(pattern) {
                    return Err(BadRule::Syntax);
                }
                match self.keys.iter_mut().find(|(_, p)| p == pattern) {
                    Some((old, _)) => *old |= perm,
                    None => self.keys.push((perm, pattern.to_vec())),
                }
                Ok(())
            }
            b'&' => {
                if self.all_channels {
                    return Err(BadRule::ChannelAfterAll);
                }
                let pattern = &op[1..];
                if has_spaces(pattern) {
                    return Err(BadRule::Syntax);
                }
                if !self.channels.iter().any(|p| p == pattern) {
                    self.channels.push(pattern.to_vec());
                }
                Ok(())
            }
            b'+' | b'-' if op.len() > 1 => self.command_rule(op[0] == b'+', &op[1..]),
            _ => Err(BadRule::Syntax),
        }
    }

    /// `-@all +get`: the command rules.
    pub fn describe_commands(&self) -> String {
        let rules: Vec<String> = self
            .rules
            .iter()
            .map(|(allow, r)| format!("{}{r}", if *allow { '+' } else { '-' }))
            .collect();
        rules.join(" ")
    }

    /// `~a %R~b`: the key patterns.
    pub fn describe_keys(&self) -> Vec<u8> {
        if self.all_keys {
            return b"~*".to_vec();
        }
        let shown: Vec<Vec<u8>> = self
            .keys
            .iter()
            .map(|(perm, p)| {
                let prefix: &[u8] = match *perm {
                    READ => b"%R~",
                    WRITE => b"%W~",
                    _ => b"~",
                };
                [prefix, p].concat()
            })
            .collect();
        shown.join(&b' ')
    }

    /// `&a &b`: the channel patterns.
    pub fn describe_channels(&self) -> Vec<u8> {
        if self.all_channels {
            return b"&*".to_vec();
        }
        let shown: Vec<Vec<u8>> = self
            .channels
            .iter()
            .map(|p| [b"&", p.as_slice()].concat())
            .collect();
        shown.join(&b' ')
    }

    /// The selector as rules that rebuild it.
    fn describe(&self) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = Vec::new();
        let words = |b: Vec<u8>| {
            b.split(|c| *c == b' ')
                .filter(|w| !w.is_empty())
                .map(<[u8]>::to_vec)
                .collect::<Vec<_>>()
        };
        out.extend(words(self.describe_keys()));
        if !self.all_channels {
            out.push(b"resetchannels".to_vec());
        }
        out.extend(words(self.describe_channels()));
        out.extend(words(self.describe_commands().into_bytes()));
        out
    }
}

/// What a user may do, and how to authenticate as them.
#[derive(Clone, Debug, PartialEq)]
pub struct Rules {
    pub enabled: bool,
    /// Any password will do.
    pub nopass: bool,
    /// Kept for `ACL LIST`: every `RESTORE` payload is checked here.
    pub skip_sanitize: bool,
    /// SHA-256 of each password, in lowercase hexadecimal.
    pub passwords: Vec<String>,
    /// The user's own rules first, then the `(...)` selectors.
    pub selectors: Vec<Selector>,
}

impl Rules {
    /// A new user: disabled, no password, nothing allowed.
    pub fn new(all_channels: bool) -> Rules {
        Rules {
            enabled: false,
            nopass: false,
            skip_sanitize: false,
            passwords: Vec::new(),
            selectors: vec![Selector::new(all_channels)],
        }
    }

    /// `on nopass ~* &* +@all`: the default user to begin with.
    pub fn superuser() -> Rules {
        let mut r = Rules::new(true);
        r.enabled = true;
        r.nopass = true;
        r.selectors[0].all_keys = true;
        r.selectors[0].set_all_commands(true);
        r
    }

    pub fn set_password(&mut self, password: Option<&str>) {
        self.passwords = password
            .map(|p| hash_password(p.as_bytes()))
            .into_iter()
            .collect();
        self.nopass = password.is_none();
    }

    fn unrestricted(&self) -> bool {
        self.selectors.iter().any(Selector::unrestricted)
    }

    /// Applies one rule. `all_channels`: whether `reset` allows every
    /// channel (`acl-pubsub-default`).
    fn apply(&mut self, op: &[u8], all_channels: bool) -> Result<(), BadRule> {
        let Some(&first) = op.first() else {
            return Ok(());
        };
        match op.to_ascii_lowercase().as_slice() {
            b"on" => self.enabled = true,
            b"off" => self.enabled = false,
            b"nopass" => {
                self.nopass = true;
                self.passwords.clear();
            }
            b"resetpass" => {
                self.nopass = false;
                self.passwords.clear();
            }
            b"skip-sanitize-payload" => self.skip_sanitize = true,
            b"sanitize-payload" => self.skip_sanitize = false,
            b"clearselectors" => self.selectors.truncate(1),
            b"reset" => *self = Rules::new(all_channels),
            _ => match first {
                b'>' | b'#' => {
                    let hash = if first == b'>' {
                        hash_password(&op[1..])
                    } else {
                        valid_hash(&op[1..])?
                    };
                    if !self.passwords.contains(&hash) {
                        self.passwords.push(hash);
                    }
                    self.nopass = false;
                }
                b'<' | b'!' => {
                    let hash = if first == b'<' {
                        hash_password(&op[1..])
                    } else {
                        valid_hash(&op[1..])?
                    };
                    let at = self.passwords.iter().position(|p| *p == hash);
                    self.passwords.remove(at.ok_or(BadRule::NoSuchPassword)?);
                }
                b'(' => {
                    let inner = op
                        .strip_suffix(b")")
                        .and_then(|o| o.strip_prefix(b"("))
                        .ok_or(BadRule::Syntax)?;
                    let mut s = Selector::new(all_channels);
                    for op in inner.split(|b| *b == b' ').filter(|w| !w.is_empty()) {
                        s.apply(op)?;
                    }
                    self.selectors.push(s);
                }
                _ => self.selectors[0].apply(op)?,
            },
        }
        Ok(())
    }

    /// Applies rules given as words, a `(...)` selector possibly spread
    /// over several. The error is the whole message.
    pub fn apply_all(&mut self, words: &[Vec<u8>], all_channels: bool) -> Result<(), String> {
        for op in merge_selectors(words)? {
            self.apply(&op, all_channels).map_err(|e| {
                format!(
                    "Error in ACL SETUSER modifier '{}': {e}",
                    String::from_utf8_lossy(&op)
                )
            })?;
        }
        Ok(())
    }

    /// The flags `ACL LIST` and `ACL GETUSER` show.
    pub fn flags(&self) -> Vec<&'static str> {
        let mut out = vec![if self.enabled { "on" } else { "off" }];
        if self.nopass {
            out.push("nopass");
        }
        out.push(if self.skip_sanitize {
            "skip-sanitize-payload"
        } else {
            "sanitize-payload"
        });
        out
    }

    /// Words that rebuild the user on top of a new one.
    pub fn describe(&self) -> Vec<Vec<u8>> {
        let mut out: Vec<Vec<u8>> = self.flags().iter().map(|f| f.as_bytes().to_vec()).collect();
        out.extend(self.passwords.iter().map(|p| format!("#{p}").into_bytes()));
        out.extend(self.selectors[0].describe());
        for s in &self.selectors[1..] {
            out.push([b"(", s.describe().join(&b' ').as_slice(), b")"].concat());
        }
        out
    }
}

/// Joins the words of each `( ... )` into one.
fn merge_selectors(words: &[Vec<u8>]) -> Result<Vec<Vec<u8>>, String> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut open: Option<Vec<u8>> = None;
    for w in words {
        let mut cur = match open.take() {
            Some(mut sel) => {
                sel.push(b' ');
                sel.extend_from_slice(w);
                sel
            }
            None if w.first() == Some(&b'(') => w.clone(),
            None => {
                out.push(w.clone());
                continue;
            }
        };
        if cur.last() == Some(&b')') {
            out.push(std::mem::take(&mut cur));
        } else {
            open = Some(cur);
        }
    }
    match open {
        // The first word of the selector is what the reference server names.
        Some(sel) => Err(format!(
            "Unmatched parenthesis in acl selector starting at '{}'.",
            String::from_utf8_lossy(sel.split(|b| *b == b' ').next().unwrap_or_default())
        )),
        None => Ok(out),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn hash_password(password: &[u8]) -> String {
    hex(aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, password).as_ref())
}

fn valid_hash(raw: &[u8]) -> Result<String, BadRule> {
    let ok = raw.len() == 64
        && raw
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b));
    ok.then(|| String::from_utf8_lossy(raw).into_owned())
        .ok_or(BadRule::BadHash)
}

/// `bits` random bits in hexadecimal (`ACL GENPASS`).
pub fn random_hex(bits: usize) -> Option<String> {
    use aws_lc_rs::rand::SecureRandom;
    let chars = bits.div_ceil(4);
    let mut buf = vec![0u8; chars.div_ceil(2)];
    aws_lc_rs::rand::SystemRandom::new().fill(&mut buf).ok()?;
    let mut s = hex(&buf);
    s.truncate(chars);
    Some(s)
}

pub fn valid_user_name(name: &[u8]) -> bool {
    !has_spaces(name)
}

/// A user, shared by the connections authenticated as them.
#[derive(Debug)]
pub struct User {
    pub name: Vec<u8>,
    /// May do anything: commands needn't be checked.
    unrestricted: AtomicBool,
    rules: RwLock<Arc<Rules>>,
}

impl User {
    pub fn new(name: &[u8], rules: Rules) -> User {
        User {
            name: name.to_vec(),
            unrestricted: AtomicBool::new(rules.unrestricted()),
            rules: RwLock::new(Arc::new(rules)),
        }
    }

    /// Who runs commands that come from no connection (loading the AOF).
    pub fn internal() -> Arc<User> {
        Arc::new(User::new(DEFAULT_USER, Rules::superuser()))
    }

    #[inline]
    pub fn is_unrestricted(&self) -> bool {
        self.unrestricted.load(Ordering::Acquire)
    }

    pub fn rules(&self) -> Arc<Rules> {
        Arc::clone(&self.rules.read().unwrap_or_else(|p| p.into_inner()))
    }

    fn set_rules(&self, rules: Rules) {
        let mut current = self.rules.write().unwrap_or_else(|p| p.into_inner());
        self.unrestricted
            .store(rules.unrestricted(), Ordering::Release);
        *current = Arc::new(rules);
    }
}

/// What was denied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Command,
    Key,
    Channel,
    Auth,
}

impl Reason {
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Command => "command",
            Reason::Key => "key",
            Reason::Channel => "channel",
            Reason::Auth => "auth",
        }
    }
}

/// An `ACL LOG` entry.
#[derive(Clone, Debug)]
pub struct Denial {
    pub id: u64,
    pub count: u64,
    pub reason: Reason,
    pub context: &'static str,
    pub object: Vec<u8>,
    pub username: Vec<u8>,
    pub client: String,
    pub created_ms: u64,
    pub updated_ms: u64,
}

#[derive(Default)]
struct Log {
    /// Newest first.
    entries: VecDeque<Denial>,
    next_id: u64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

pub fn unix_ms() -> u64 {
    crate::clock::unix_now().as_millis() as u64
}

/// Every user, and the log of what they were denied.
pub struct Acl {
    default: Arc<User>,
    /// By name, the default user included.
    users: Mutex<BTreeMap<Vec<u8>, Arc<User>>>,
    log: Mutex<Log>,
    log_max: AtomicUsize,
    /// `acl-pubsub-default allchannels`: new users may use every channel.
    all_channels: AtomicBool,
    /// Denials for lack of: a command, a key, a channel, the password.
    denied: [AtomicU64; 4],
}

/// Users named in a config or ACL file, with their rules' words.
pub type Declared = Vec<(Vec<u8>, Vec<Vec<u8>>)>;

/// Builds the users of a config file (`user` lines). The first error is
/// returned whole.
pub fn build(declared: &Declared, all_channels: bool) -> Result<Vec<(Vec<u8>, Rules)>, String> {
    let mut out: Vec<(Vec<u8>, Rules)> = Vec::new();
    for (name, words) in declared {
        let shown = String::from_utf8_lossy(name);
        if !valid_user_name(name) {
            return Err("Spaces not allowed in ACL usernames".into());
        }
        if out.iter().any(|(n, _)| n == name) {
            return Err(format!("User '{shown}' is defined twice"));
        }
        let mut rules = Rules::new(all_channels);
        rules
            .apply_all(words, all_channels)
            .map_err(|e| format!("user '{shown}': {e}"))?;
        out.push((name.clone(), rules));
    }
    Ok(out)
}

/// Reads an ACL file: `user <name> <rule> ...` per line, `#` comments.
pub fn read_file(path: &Path, all_channels: bool) -> Result<Vec<(Vec<u8>, Rules)>, String> {
    let bytes = std::fs::read(path)
        .map_err(|e| format!("Error loading ACLs, opening file '{}': {e}", path.display()))?;
    let mut out: Vec<(Vec<u8>, Rules)> = Vec::new();
    let mut errors = String::new();
    for (n, line) in bytes.split(|b| *b == b'\n').enumerate() {
        let line = line.trim_ascii();
        if line.is_empty() || line[0] == b'#' {
            continue;
        }
        let words: Vec<Vec<u8>> = line
            .split(|b| b.is_ascii_whitespace())
            .filter(|w| !w.is_empty())
            .map(<[u8]>::to_vec)
            .collect();
        let result = if words[0] != b"user" || words.len() < 2 {
            Err("should start with user keyword followed by the username".to_string())
        } else {
            build(&vec![(words[1].clone(), words[2..].to_vec())], all_channels).and_then(|mut u| {
                let user = u.pop().expect("one user");
                if out.iter().any(|(name, _)| *name == user.0) {
                    return Err(format!(
                        "user '{}' is defined twice",
                        String::from_utf8_lossy(&user.0)
                    ));
                }
                out.push(user);
                Ok(())
            })
        };
        if let Err(e) = result {
            errors.push_str(&format!("{}:{}: {e}. ", path.display(), n + 1));
        }
    }
    if errors.is_empty() {
        Ok(out)
    } else {
        Err(format!(
            "{errors}WARNING: ACL errors detected, no change to the previously active ACL rules \
             was performed"
        ))
    }
}

impl Acl {
    /// The default user (with `password`, if any) and `users`, whose own
    /// entry for the default user wins.
    pub fn new(
        password: Option<&str>,
        users: Vec<(Vec<u8>, Rules)>,
        all_channels: bool,
        log_max: usize,
    ) -> Acl {
        let mut rules = Rules::superuser();
        rules.set_password(password);
        let default = Arc::new(User::new(DEFAULT_USER, rules));
        let acl = Acl {
            users: Mutex::new(BTreeMap::from([(
                DEFAULT_USER.to_vec(),
                Arc::clone(&default),
            )])),
            default,
            log: Mutex::default(),
            log_max: AtomicUsize::new(log_max),
            all_channels: AtomicBool::new(all_channels),
            denied: Default::default(),
        };
        for (name, rules) in users {
            acl.set(&name, rules);
        }
        acl
    }

    pub fn default_user(&self) -> &Arc<User> {
        &self.default
    }

    pub fn get(&self, name: &[u8]) -> Option<Arc<User>> {
        lock(&self.users).get(name).cloned()
    }

    /// Every user, by name.
    pub fn all(&self) -> Vec<Arc<User>> {
        lock(&self.users).values().cloned().collect()
    }

    /// Gives `name` these rules, creating the user if need be.
    fn set(&self, name: &[u8], rules: Rules) -> Arc<User> {
        let mut users = lock(&self.users);
        match users.get(name) {
            Some(user) => {
                user.set_rules(rules);
                Arc::clone(user)
            }
            None => {
                let user = Arc::new(User::new(name, rules));
                users.insert(name.to_vec(), Arc::clone(&user));
                user
            }
        }
    }

    /// `ACL SETUSER`: all of the rules or none.
    pub fn set_user(&self, name: &[u8], words: &[Vec<u8>]) -> Result<Arc<User>, String> {
        let all_channels = self.all_channels();
        let mut rules = match self.get(name) {
            Some(user) => (*user.rules()).clone(),
            None => Rules::new(all_channels),
        };
        rules.apply_all(words, all_channels)?;
        Ok(self.set(name, rules))
    }

    /// Removes a user; connections still holding them may do nothing more.
    pub fn remove(&self, name: &[u8]) -> Option<Arc<User>> {
        let user = lock(&self.users).remove(name)?;
        user.set_rules(Rules::new(false));
        Some(user)
    }

    /// Replaces every user by those of an ACL file. A file that doesn't
    /// name the default user leaves it as `requirepass` has it. Returns
    /// the users that are gone.
    pub fn replace(&self, users: Vec<(Vec<u8>, Rules)>, password: Option<&str>) -> Vec<Arc<User>> {
        let gone: Vec<Vec<u8>> = self
            .all()
            .iter()
            .map(|u| u.name.clone())
            .filter(|n| n != DEFAULT_USER && !users.iter().any(|(name, _)| name == n))
            .collect();
        if !users.iter().any(|(name, _)| name == DEFAULT_USER) {
            let mut rules = Rules::superuser();
            rules.set_password(password);
            self.default.set_rules(rules);
        }
        for (name, rules) in users {
            self.set(&name, rules);
        }
        gone.iter().filter_map(|n| self.remove(n)).collect()
    }

    /// `requirepass`: the default user's password.
    pub fn set_default_password(&self, password: Option<&str>) {
        let mut rules = (*self.default.rules()).clone();
        rules.set_password(password);
        self.default.set_rules(rules);
    }

    /// The user `name` if they are enabled and `password` is one of
    /// theirs. The time it takes tells nothing about the passwords.
    pub fn authenticate(&self, name: &[u8], password: &[u8]) -> Option<Arc<User>> {
        let user = self.get(name)?;
        let rules = user.rules();
        if !rules.enabled {
            return None;
        }
        let given = hash_password(password);
        // Every password is compared, each in full.
        let known = rules.passwords.iter().fold(false, |found, p| {
            let diff = p
                .bytes()
                .zip(given.bytes())
                .fold(0, |diff, (a, b)| diff | (a ^ b));
            found | (diff == 0)
        });
        (rules.nopass || known).then_some(user)
    }

    pub fn all_channels(&self) -> bool {
        self.all_channels.load(Ordering::Relaxed)
    }

    pub fn set_all_channels(&self, v: bool) {
        self.all_channels.store(v, Ordering::Relaxed);
    }

    pub fn log_max(&self) -> usize {
        self.log_max.load(Ordering::Relaxed)
    }

    pub fn set_log_max(&self, v: usize) {
        self.log_max.store(v, Ordering::Relaxed);
        lock(&self.log).entries.truncate(v);
    }

    /// Counts a denial and logs it, together with similar ones shortly
    /// before.
    pub fn log_denial(
        &self,
        reason: Reason,
        context: &'static str,
        object: &[u8],
        username: &[u8],
        client: String,
    ) {
        self.denied[reason as usize].fetch_add(1, Ordering::Relaxed);
        let now = unix_ms();
        let max = self.log_max();
        let mut log = lock(&self.log);
        let same = log.entries.iter().position(|e| {
            e.reason == reason
                && e.context == context
                && now.saturating_sub(e.updated_ms) <= LOG_GROUPING_MS
                && e.object == object
                && e.username == username
        });
        let entry = match same.and_then(|i| log.entries.remove(i)) {
            Some(mut e) => {
                e.count += 1;
                e.updated_ms = now;
                e.client = client;
                e
            }
            None => {
                let id = log.next_id;
                log.next_id += 1;
                Denial {
                    id,
                    count: 1,
                    reason,
                    context,
                    object: object.to_vec(),
                    username: username.to_vec(),
                    client,
                    created_ms: now,
                    updated_ms: now,
                }
            }
        };
        log.entries.push_front(entry);
        log.entries.truncate(max);
    }

    /// The newest `count` denials.
    pub fn denials(&self, count: usize) -> Vec<Denial> {
        lock(&self.log)
            .entries
            .iter()
            .take(count)
            .cloned()
            .collect()
    }

    pub fn clear_log(&self) {
        lock(&self.log).entries.clear();
    }

    /// Denials so far, for `INFO stats`.
    pub fn denied(&self, reason: Reason) -> u64 {
        self.denied[reason as usize].load(Ordering::Relaxed)
    }

    pub fn reset_denied(&self) {
        for d in &self.denied {
            d.store(0, Ordering::Relaxed);
        }
    }

    /// `user <name> <rule> ...` for every user.
    pub fn list(&self) -> Vec<Vec<u8>> {
        self.all()
            .iter()
            .map(|u| {
                let mut words = vec![b"user".to_vec(), u.name.clone()];
                words.extend(u.rules().describe());
                words.join(&b' ')
            })
            .collect()
    }

    /// The `user` lines `CONFIG REWRITE` writes: none while there is only
    /// the default user as `requirepass` leaves it.
    pub fn config_lines(&self, password: Option<&str>) -> Vec<Vec<String>> {
        let mut plain = Rules::superuser();
        plain.set_password(password);
        let users = self.all();
        if users.len() == 1 && *self.default.rules() == plain {
            return Vec::new();
        }
        users
            .iter()
            .map(|u| {
                std::iter::once(u.name.clone())
                    .chain(u.rules().describe())
                    .map(|w| String::from_utf8_lossy(&w).into_owned())
                    .collect()
            })
            .collect()
    }

    /// `ACL SAVE`: writes the users to a new file that takes the place of
    /// `path`, so a crash leaves the old one or the new one.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        use std::io::Write;
        // Through a link, the file it points to is replaced.
        let path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let mut name = path.clone().into_os_string();
        name.push(format!(".tmp-{}", std::process::id()));
        let tmp = std::path::PathBuf::from(name);
        let write = || {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
            let mut f = opts.open(&tmp)?;
            if let Ok(old) = std::fs::metadata(&path) {
                f.set_permissions(old.permissions())?;
            }
            for line in self.list() {
                f.write_all(&line)?;
                f.write_all(b"\n")?;
            }
            f.sync_all()?;
            std::fs::rename(&tmp, &path)
        };
        let result = write();
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(s: &str) -> Vec<Vec<u8>> {
        s.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    fn rules(s: &str) -> Rules {
        let mut r = Rules::new(false);
        r.apply_all(&words(s), false).unwrap();
        r
    }

    fn text(r: &Rules) -> String {
        String::from_utf8(r.describe().join(&b' ')).unwrap()
    }

    #[test]
    fn describes_what_it_parses() {
        let r = rules("on >pw ~a:* %R~b:* &ch* +@read -get +client|id +select|0 (~x:* +set)");
        assert_eq!(
            text(&r),
            "on sanitize-payload \
             #30c952fab122c3f9759f02a6d95c3758b246b4fee239957b2d4fee46e26170c4 ~a:* %R~b:* \
             resetchannels &ch* -@all +@read -get +client|id +select|0 \
             (~x:* resetchannels -@all +set)"
        );
        // Reading the text back gives the same rules.
        assert_eq!(rules(&text(&r)), r);
        assert_eq!(rules(&text(&Rules::superuser())), Rules::superuser());
        assert_eq!(rules("on ~a reset"), Rules::new(false));
    }

    #[test]
    fn later_rules_replace_earlier_ones() {
        let r = rules("+client|id +client|list +get +client -get +@read -@read");
        assert_eq!(
            r.selectors[0].describe_commands(),
            "-@all +client -get -@read"
        );
        assert_eq!(
            rules("%R~k %W~k").selectors[0].describe_keys(),
            b"~k".to_vec()
        );
        // Commands only the reference server has are kept.
        let r = rules("+@all -debug -client|tracking");
        assert_eq!(
            r.selectors[0].describe_commands(),
            "+@all -debug -client|tracking"
        );
    }

    #[test]
    fn taking_a_command_away_restricts() {
        let mut r = Rules::superuser();
        assert!(r.unrestricted());
        r.apply(b"-flushall", false).unwrap();
        assert!(!r.unrestricted());
        r.apply(b"+@all", false).unwrap();
        assert!(r.unrestricted());
        r.apply(b"resetkeys", false).unwrap();
        assert!(!r.unrestricted());
    }

    #[test]
    fn passwords() {
        let acl = Acl::new(Some("s3cret"), Vec::new(), false, 10);
        assert!(acl.authenticate(b"default", b"s3cret").is_some());
        for bad in ["s3cre", "s3cretX", "S3cret", ""] {
            assert!(acl.authenticate(b"default", bad.as_bytes()).is_none());
        }
        acl.set_user(b"bob", &words("on >a >b")).unwrap();
        assert!(acl.authenticate(b"bob", b"b").is_some());
        acl.set_user(b"bob", &words("<b")).unwrap();
        assert!(acl.authenticate(b"bob", b"b").is_none());
        assert!(acl.authenticate(b"bob", b"a").is_some());
        acl.set_user(b"bob", &words("off")).unwrap();
        assert!(acl.authenticate(b"bob", b"a").is_none());
        // Without a password (and without nopass) nobody gets in.
        acl.set_user(b"eve", &words("on")).unwrap();
        assert!(acl.authenticate(b"eve", b"").is_none());
    }

    #[test]
    fn set_user_is_all_or_nothing() {
        let acl = Acl::new(None, Vec::new(), false, 10);
        let e = acl.set_user(b"bob", &words("on ~a +nosuch")).unwrap_err();
        assert_eq!(
            e,
            "Error in ACL SETUSER modifier '+nosuch': Unknown command or category name in ACL"
        );
        assert!(acl.get(b"bob").is_none());
        let e = acl.set_user(b"bob", &words("(+get ~a")).unwrap_err();
        assert_eq!(
            e,
            "Unmatched parenthesis in acl selector starting at '(+get'."
        );
    }

    #[test]
    fn files_round_trip() {
        let path = std::env::temp_dir().join(format!("nameokv-acl-{}", std::process::id()));
        let acl = Acl::new(Some("pw"), Vec::new(), false, 10);
        let bob = acl.set_user(b"bob", &words("on >x ~a* +get")).unwrap();
        acl.save(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let saved = acl.list();
        acl.set_user(b"eve", &words("on nopass")).unwrap();
        let gone = acl.replace(read_file(&path, false).unwrap(), Some("pw"));
        assert_eq!(gone.len(), 1);
        assert_eq!(acl.list(), saved);
        assert!(Arc::ptr_eq(&bob, &acl.get(b"bob").unwrap()));
        // A file without the default user keeps its password.
        std::fs::write(&path, "# only bob\n\nuser bob on nopass\n").unwrap();
        acl.replace(read_file(&path, false).unwrap(), Some("pw"));
        assert!(acl.authenticate(b"default", b"no").is_none());
        // Errors name their line, and all of them are reported.
        std::fs::write(&path, "user a +nosuch\nbob\nuser b on\nuser b on\n").unwrap();
        let e = read_file(&path, false).unwrap_err();
        assert!(
            e.contains(":1: ") && e.contains(":2: ") && e.contains(":4: "),
            "{e}"
        );
        std::fs::remove_file(&path).unwrap();
    }
}
