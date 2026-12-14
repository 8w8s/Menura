//! Menura extension registry, INFO parsing and subprotocol negotiation.

use crate::codec::{
    decode_extensions, encode_extensions, CodecError, Extension, VERSION_MAJOR, VERSION_MINOR,
};

pub const EXT_UDP: u8 = 0x01;
pub const EXT_PASSWORD: u8 = 0x02;
pub const EXT_KEY: u8 = 0x03;
pub const EXT_MOTD: u8 = 0x04;
pub const EXT_STREAM_OPEN: u8 = 0x05;

pub const EXT_RACING: u8 = 0x40;
pub const EXT_PICKING: u8 = 0x41;
pub const EXT_PRIORITY: u8 = 0x42;
pub const EXT_RESUME: u8 = 0x43;
pub const EXT_METERING: u8 = 0x44;
pub const EXT_DIAG: u8 = 0x45;
pub const EXT_BATCH: u8 = 0x46;
pub const EXT_FLOW: u8 = 0x47;
/// NativeTransit lifecycle: HALF_CLOSE and ABORT on a live stream.
pub const EXT_NATIVE: u8 = 0x48;
/// Warm pool hints: the client names hosts it expects to need next.
pub const EXT_HINTS: u8 = 0x49;

pub const CLIENT_SUBPROTOCOLS: [&str; 2] = ["wisp", "wisp+menura"];
pub const MENURA_SUBPROTOCOL: &str = "wisp+menura";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MenuraExt {
    Racing,
    Picking,
    Priority,
    Resume,
    Metering,
    Diag,
    Batch,
    Flow,
    Native,
    Hints,
}

impl MenuraExt {
    pub const ALL: [Self; 9] = [
        Self::Racing,
        Self::Picking,
        Self::Priority,
        Self::Resume,
        Self::Metering,
        Self::Diag,
        Self::Batch,
        Self::Flow,
        Self::Native,
    ];

    pub const fn id(self) -> u8 {
        match self {
            Self::Racing => EXT_RACING,
            Self::Picking => EXT_PICKING,
            Self::Priority => EXT_PRIORITY,
            Self::Resume => EXT_RESUME,
            Self::Metering => EXT_METERING,
            Self::Diag => EXT_DIAG,
            Self::Batch => EXT_BATCH,
            Self::Flow => EXT_FLOW,
            Self::Native => EXT_NATIVE,
            Self::Hints => EXT_HINTS,
        }
    }

    pub const fn from_id(id: u8) -> Option<Self> {
        match id {
            EXT_RACING => Some(Self::Racing),
            EXT_PICKING => Some(Self::Picking),
            EXT_PRIORITY => Some(Self::Priority),
            EXT_RESUME => Some(Self::Resume),
            EXT_METERING => Some(Self::Metering),
            EXT_DIAG => Some(Self::Diag),
            EXT_BATCH => Some(Self::Batch),
            EXT_FLOW => Some(Self::Flow),
            EXT_NATIVE => Some(Self::Native),
            EXT_HINTS => Some(Self::Hints),
            _ => None,
        }
    }

    pub const fn bit(self) -> u16 {
        1u16 << (self.id() - EXT_RACING)
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Racing => "racing",
            Self::Picking => "picking",
            Self::Priority => "priority",
            Self::Resume => "resume",
            Self::Metering => "metering",
            Self::Diag => "diag",
            Self::Batch => "batch",
            Self::Flow => "flow",
            Self::Native => "native",
            Self::Hints => "hints",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MenuraExtensions(u16);

impl MenuraExtensions {
    pub const fn none() -> Self {
        Self(0)
    }

    pub fn all() -> Self {
        let mut set = Self::none();
        for ext in MenuraExt::ALL {
            set.insert(ext);
        }
        set
    }

    pub const fn bits(self) -> u16 {
        self.0
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn has(self, ext: MenuraExt) -> bool {
        self.0 & ext.bit() != 0
    }

    pub fn insert(&mut self, ext: MenuraExt) {
        self.0 |= ext.bit();
    }

    pub const fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn is_subset_of(self, other: Self) -> bool {
        self.0 & !other.0 == 0
    }

    pub fn names(self) -> Vec<&'static str> {
        MenuraExt::ALL
            .into_iter()
            .filter(|ext| self.has(*ext))
            .map(MenuraExt::name)
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PasswordAuth {
    pub required: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyAuth<'a> {
    pub required: bool,
    pub algorithms: u8,
    pub challenge: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerInfo<'a> {
    pub version: (u8, u8),
    pub udp: bool,
    pub stream_open_confirm: bool,
    pub motd: Option<&'a str>,
    pub password: Option<PasswordAuth>,
    pub key: Option<KeyAuth<'a>>,
    pub menura: MenuraExtensions,
}

impl<'a> ServerInfo<'a> {
    pub fn parse(major: u8, minor: u8, extensions: &'a [u8]) -> Result<Self, CodecError> {
        let entries = decode_extensions(extensions)?;
        let mut info = Self {
            version: (major, minor),
            udp: false,
            stream_open_confirm: false,
            motd: None,
            password: None,
            key: None,
            menura: MenuraExtensions::none(),
        };
        for entry in entries {
            match entry.id {
                EXT_UDP => info.udp = true,
                EXT_STREAM_OPEN => info.stream_open_confirm = true,
                EXT_MOTD => {
                    info.motd = core::str::from_utf8(entry.metadata).ok();
                }
                EXT_PASSWORD => {
                    info.password = Some(PasswordAuth {
                        required: entry.metadata.first().is_some_and(|byte| *byte != 0),
                    });
                }
                EXT_KEY => {
                    if let [required, algorithms, challenge @ ..] = entry.metadata {
                        info.key = Some(KeyAuth {
                            required: *required != 0,
                            algorithms: *algorithms,
                            challenge,
                        });
                    }
                }
                other => {
                    if let Some(ext) = MenuraExt::from_id(other) {
                        info.menura.insert(ext);
                    }
                }
            }
        }
        Ok(info)
    }

    pub const fn auth_required(&self) -> bool {
        matches!(self.password, Some(PasswordAuth { required: true }))
            || matches!(self.key, Some(KeyAuth { required: true, .. }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Negotiated {
    pub version: (u8, u8),
    pub menura: MenuraExtensions,
    pub udp: bool,
    pub stream_open_confirm: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NegotiateError {
    IncompatibleExtensions,
}

pub fn negotiate(
    server: &ServerInfo<'_>,
    client: MenuraExtensions,
    required: MenuraExtensions,
) -> Result<Negotiated, NegotiateError> {
    let common = client.intersect(server.menura);
    if !required.is_subset_of(common) {
        return Err(NegotiateError::IncompatibleExtensions);
    }
    let version = (
        server.version.0.min(VERSION_MAJOR),
        server.version.1.min(VERSION_MINOR),
    );
    Ok(Negotiated {
        version,
        menura: common,
        udp: server.udp,
        stream_open_confirm: server.stream_open_confirm,
    })
}

pub fn client_extensions(
    menura: MenuraExtensions,
    udp: bool,
    resume_token: Option<&[u8]>,
) -> Vec<u8> {
    let mut entries = Vec::new();
    if udp {
        entries.push(Extension {
            id: EXT_UDP,
            metadata: &[],
        });
    }
    for ext in MenuraExt::ALL {
        if menura.has(ext) {
            let metadata = match (ext, resume_token) {
                (MenuraExt::Resume, Some(token)) => token,
                _ => &[],
            };
            entries.push(Extension {
                id: ext.id(),
                metadata,
            });
        }
    }
    let mut out = Vec::new();
    encode_extensions(&entries, &mut out);
    out
}

pub fn server_extensions(
    menura: MenuraExtensions,
    udp: bool,
    motd: Option<&str>,
    password_required: bool,
    key_challenge: Option<&[u8]>,
) -> Vec<u8> {
    let mut entries = Vec::new();
    let mut key_metadata = Vec::new();
    if udp {
        entries.push(Extension {
            id: EXT_UDP,
            metadata: &[],
        });
    }
    if password_required {
        entries.push(Extension {
            id: EXT_PASSWORD,
            metadata: &[1],
        });
    }
    if let Some(challenge) = key_challenge {
        key_metadata.push(1);
        key_metadata.push(ALG_ED25519);
        key_metadata.extend_from_slice(challenge);
        entries.push(Extension {
            id: EXT_KEY,
            metadata: &key_metadata,
        });
    }
    if let Some(text) = motd {
        entries.push(Extension {
            id: EXT_MOTD,
            metadata: text.as_bytes(),
        });
    }
    for ext in MenuraExt::ALL {
        if menura.has(ext) {
            entries.push(Extension {
                id: ext.id(),
                metadata: &[],
            });
        }
    }
    // HINTS is deliberately outside `ALL` so a relay that cannot run a warm
    // pool never advertises it. That also means the loop above cannot reach
    // it, so without this line the greeting silently loses 0x49.
    if menura.has(MenuraExt::Hints) {
        entries.push(Extension {
            id: MenuraExt::Hints.id(),
            metadata: &[],
        });
    }
    let mut out = Vec::new();
    encode_extensions(&entries, &mut out);
    out
}

pub fn password_metadata(username: &str, password: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + username.len() + password.len());
    out.push(u8::try_from(username.len()).expect("username fits u8"));
    out.extend_from_slice(username.as_bytes());
    out.extend_from_slice(password.as_bytes());
    out
}

pub fn parse_password_metadata(metadata: &[u8]) -> Option<(&str, &str)> {
    let (len, rest) = metadata.split_first()?;
    let split = *len as usize;
    let username = core::str::from_utf8(rest.get(..split)?).ok()?;
    let password = core::str::from_utf8(rest.get(split..)?).ok()?;
    Some((username, password))
}

pub fn key_auth_metadata(
    username: &str,
    algorithm: u8,
    public_key: &[u8; 32],
    signature: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + username.len() + 1 + 32 + signature.len());
    out.push(u8::try_from(username.len()).expect("username fits u8"));
    out.extend_from_slice(username.as_bytes());
    out.push(algorithm);
    out.extend_from_slice(public_key);
    out.extend_from_slice(signature);
    out
}

pub fn parse_key_auth_metadata(metadata: &[u8]) -> Option<(&str, u8, [u8; 32], &[u8])> {
    let (len, rest) = metadata.split_first()?;
    let split = *len as usize;
    let username = core::str::from_utf8(rest.get(..split)?).ok()?;
    let tail = rest.get(split..)?;
    let (algorithm, tail) = tail.split_first()?;
    let public_key: [u8; 32] = tail.get(..32)?.try_into().ok()?;
    let signature = tail.get(32..)?;
    Some((username, *algorithm, public_key, signature))
}

pub const ALG_ED25519: u8 = 0b0000_0001;
