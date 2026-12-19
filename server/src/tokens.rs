//! Bearer tokens: `$OPENBOARD_DATA/tokens.json` holds a name, a kind and a SHA-256 hash per token.
//! The token itself is printed once when it's made and never stored. The file is read on every
//! request, so `token revoke` takes effect without restarting the server.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// An AI agent: `/v1/mcp` only.
    Agent,
    /// One of the user's devices: `/v1/sync/*` only.
    Device,
}

impl Kind {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "agent" => Some(Self::Agent),
            "device" => Some(Self::Device),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Device => "device",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub name: String,
    pub kind: Kind,
    /// Hex SHA-256 of the token.
    pub hash: String,
    /// Unix seconds.
    pub created_at: u64,
}

pub fn hash(token: &str) -> String {
    Sha256::digest(token.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn same(a: &str, b: &str) -> bool {
    // Both are fixed-length hex digests; compare without stopping at the first difference.
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |diff, (x, y)| diff | (x ^ y)) == 0
}

#[derive(Debug, Clone)]
pub struct TokenStore {
    path: PathBuf,
}

impl TokenStore {
    pub fn new(data_dir: &Path) -> Self {
        Self { path: data_dir.join("tokens.json") }
    }

    pub fn list(&self) -> Result<Vec<Entry>, String> {
        match std::fs::read_to_string(&self.path) {
            Ok(text) => serde_json::from_str(&text).map_err(|error| format!("{} is damaged: {error}", self.path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(format!("Can't read {}: {error}", self.path.display())),
        }
    }

    fn save(&self, entries: &[Entry]) -> Result<(), String> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        let text = serde_json::to_string_pretty(entries).map_err(|error| error.to_string())?;
        // Write beside the file and rename, so a crash never leaves half a token list.
        let temporary = self.path.with_extension("json.tmp");
        std::fs::write(&temporary, text).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&temporary, &self.path).map_err(|error| error.to_string())
    }

    /// Makes a token and returns it. This is the only time it exists in the clear.
    pub fn add(&self, name: &str, kind: Kind) -> Result<String, String> {
        let name = name.trim();
        if name.is_empty() || name.len() > 64 || !name.chars().all(|c| c.is_alphanumeric() || "-_. ".contains(c)) {
            return Err("A token name is 1 to 64 letters, digits, spaces, '-', '_' or '.'.".into());
        }
        let mut entries = self.list()?;
        if entries.iter().any(|entry| entry.name.eq_ignore_ascii_case(name)) {
            return Err(format!("A token named '{name}' exists already."));
        }
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).map_err(|error| format!("No randomness: {error}"))?;
        let token = format!("obs_{}", bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
        let created_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        entries.push(Entry { name: name.to_string(), kind, hash: hash(&token), created_at });
        self.save(&entries)?;
        Ok(token)
    }

    pub fn revoke(&self, name: &str) -> Result<bool, String> {
        let mut entries = self.list()?;
        let before = entries.len();
        entries.retain(|entry| !entry.name.eq_ignore_ascii_case(name.trim()));
        if entries.len() == before {
            return Ok(false);
        }
        self.save(&entries)?;
        Ok(true)
    }

    /// The entry a token belongs to, if any. A damaged file lets nobody in.
    pub fn find(&self, token: &str) -> Option<Entry> {
        let wanted = hash(token);
        self.list().ok()?.into_iter().find(|entry| same(&entry.hash, &wanted))
    }
}
