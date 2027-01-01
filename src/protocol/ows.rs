//! OpenWyzeSense gateway extensions: `0x53F0` (host → gateway) / `0x53F1`
//! (gateway → host), each multiplexed by a sub-ID in the first payload byte.
//!
//! Only stock-incompatible gateways running OpenWyzeSense firmware answer
//! these; a stock dongle stays silent, which is how the host tells them apart.
//! Spec: OpenWyzeSense `docs/roaming.md` and issue https://github.com/HclX/openwyzesense/issues/41.

pub const CMD_OWS: u16 = 0x53F0;
pub const CMD_OWS_RESPONSE: u16 = 0x53F1;

pub const SUB_FLAGS: u8 = 0x01;
pub const SUB_BUILD_INFO: u8 = 0x02;
pub const SUB_NETWORK: u8 = 0x04;
pub const SUB_NV: u8 = 0x06;
pub const SUB_NET_KEY: u8 = 0x07;
pub const SUB_OTA_OFFER: u8 = 0x10;
pub const SUB_OTA_NEED: u8 = 0x11;
pub const SUB_OTA_DATA: u8 = 0x12;
pub const SUB_OTA_DONE: u8 = 0x13;
pub const SUB_OVERHEARD: u8 = 0x20;
pub const SUB_OVERHEARD_SEALED: u8 = 0x21;
pub const SUB_ADDR_RANGE: u8 = 0x23;
pub const SUB_SENSOR_INFO: u8 = 0x24;
pub const SUB_REQ_SENSOR_INFO: u8 = 0x25;
pub const SUB_SENSOR_DEBUG: u8 = 0x26;
pub const SUB_GW_BOOT: u8 = 0x27;
pub const SUB_SENSOR_CMD: u8 = 0x28;
pub const SUB_SENSOR_CMD_RSP: u8 = 0x29;
pub const SUB_PROVISION_KEY: u8 = 0x2A;
pub const SUB_COREDUMP: u8 = 0x2B;
pub const SUB_SECLINK_DIAG: u8 = 0x2C;

pub const DIAG_OP_EVENT: u8 = 0x01;
pub const DIAG_OP_STATS: u8 = 0x02;
pub const DIAG_OP_SENSORS: u8 = 0x03;

pub const DIAG_KIND_MAC_GAP: u8 = 0x01;
pub const DIAG_KIND_SL_GAP: u8 = 0x02;
pub const DIAG_KIND_SL_HELLO: u8 = 0x03;
pub const DIAG_KIND_SL_SESSION: u8 = 0x04;
pub const DIAG_KIND_SL_RESYNC: u8 = 0x05;
pub const DIAG_KIND_SL_FRAME_ERR: u8 = 0x06;
pub const DIAG_KIND_SEQ_RESET: u8 = 0x07;

pub const COREDUMP_OP_INFO: u8 = 0x00;
pub const COREDUMP_OP_READ: u8 = 0x01;
pub const COREDUMP_OP_CLEAR: u8 = 0x02;

pub const COREDUMP_ST_OK: u8 = 0;
pub const COREDUMP_ST_EMPTY: u8 = 1;
pub const COREDUMP_ST_THROTTLED: u8 = 2;
pub const COREDUMP_ST_FAIL: u8 = 3;
pub const COREDUMP_ST_RANGE: u8 = 4;

pub const COREDUMP_HDR_LEN: usize = 160;
pub const COREDUMP_SRAM_LEN: usize = 20 * 1024;
pub const COREDUMP_TOTAL_LEN: usize = COREDUMP_HDR_LEN + COREDUMP_SRAM_LEN;
pub const COREDUMP_MAX_READ: u8 = 48;

pub const CMD_CANCEL: u8 = 0x00;
pub const CMD_PING: u8 = 0x01;
pub const CMD_REQ_INFO: u8 = 0x02;
pub const CMD_IDENTIFY: u8 = 0x03;
pub const CMD_REBOOT: u8 = 0x04;
pub const CMD_CFG_GET: u8 = 0x05;
pub const CMD_CFG_SET: u8 = 0x06;
pub const CMD_CFG_LIST: u8 = 0x07;
pub const CMD_SET_NETWORK: u8 = 0x08;

pub const CMD_STATUS_OK: u8 = 0;
pub const CMD_STATUS_UNSUPPORTED: u8 = 1;
pub const CMD_STATUS_BAD_ARG: u8 = 2;
pub const CMD_STATUS_REFUSED: u8 = 3;

pub const CMD_MAX_DATA: usize = 27;
pub const CMD_ACK_MAX_DATA: usize = 19;

pub const TLV_ESCAPE: u8 = 0xFF;

pub const CFG_TYPE: u8 = 1;
pub const CFG_INVERT: u8 = 2;
pub const CFG_PULL: u8 = 3;
pub const CFG_DEBOUNCE_MS: u8 = 4;
pub const CFG_PULSE_MS: u8 = 5;
pub const CFG_TX_POWER_DBM: u8 = 16;
pub const CFG_LOW_BAT_WARN_MV: u8 = 17;
pub const CFG_OTA_MIN_MV: u8 = 18;
pub const CFG_HEARTBEAT_SEC: u8 = 24;
pub const CFG_BAT_DEBUG_SEC: u8 = 25;
pub const CFG_RESET_ALL: u8 = 62;

pub const NV_CLEAR: u8 = 0x01;
pub const NV_ADD_SENSOR: u8 = 0x03;
pub const NV_GET_SENSOR: u8 = 0x04;

pub const FLAG_DEDUP: u32 = 1 << 0;
pub const FLAG_OTA: u32 = 1 << 2;
pub const FLAG_FIX_ZERO_MAC: u32 = 1 << 1;
pub const FLAG_ANNOUNCE: u32 = 1 << 3;
pub const FLAG_ROAM: u32 = 1 << 4;
pub const FLAG_DIAG: u32 = 1 << 5;
/// The flags this host sets from its configuration; others (OTA) it leaves alone.
pub const MANAGED_FLAGS: u32 = FLAG_DEDUP | FLAG_FIX_ZERO_MAC | FLAG_ANNOUNCE | FLAG_ROAM | FLAG_DIAG;

pub const STATUS_OK: u8 = 0x00;

/// Lowest and highest short addresses a gateway may hand out.
pub const ADDR_FIRST: u16 = 0x0001;
pub const ADDR_LAST: u16 = 0xFFFD;

/// The key a `0x53F1` reply completes in the engine's pending-request map.
/// Replies are told apart by sub-ID, so each sub-ID gets its own slot; the
/// `0xF1` high byte cannot collide with a `0x43xx`/`0x53xx` command.
pub fn response_key(sub: u8) -> u16 {
    0xF100 | sub as u16
}

/// A v1 contact reports an all-zero MAC (OpenWyzeSense known-issues.md §1).
pub fn is_zero_mac(mac: &str) -> bool {
    mac.bytes().all(|b| b == 0) || mac == "00000000"
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Flags {
    pub enabled: u32,
    pub supported: u32,
}

/// `[0x01, enabled_be32, supported_be32]`
pub fn parse_flags(p: &[u8]) -> Result<Flags, String> {
    if p.len() < 9 || p[0] != SUB_FLAGS {
        return Err(format!("bad flags reply: {:02x?}", p));
    }
    Ok(Flags {
        enabled: u32::from_be_bytes([p[1], p[2], p[3], p[4]]),
        supported: u32::from_be_bytes([p[5], p[6], p[7], p[8]]),
    })
}

/// Build the 6-byte payload for `OWS_CMD_SET_NETWORK (0x08)`:
/// `[pan_be16, coord_be16, short_be16]`.
pub fn build_set_network_cmd(pan: u16, coord: u16, short_addr: u16) -> [u8; 6] {
    let p = pan.to_be_bytes();
    let c = coord.to_be_bytes();
    let s = short_addr.to_be_bytes();
    [p[0], p[1], c[0], c[1], s[0], s[1]]
}

/// Request payload for `OWS_SUB_NET_KEY` (`0x07`): `[]` to query, or `[key(16)]` to push into RAM.
pub fn build_net_key(key: Option<[u8; 16]>) -> Vec<u8> {
    let mut p = Vec::with_capacity(17);
    p.push(SUB_NET_KEY);
    if let Some(k) = key {
        p.extend_from_slice(&k);
    }
    p
}

/// Reply to `OWS_SUB_NET_KEY` (`0x07`): `[0x07, has_key(1)]`.
pub fn parse_net_key(p: &[u8]) -> Result<bool, String> {
    if p.len() < 2 || p[0] != SUB_NET_KEY {
        return Err(format!("bad net_key reply: {:02x?}", p));
    }
    Ok(p[1] != 0)
}

/// The coordinator identity a gateway presents to sensors. Gateways sharing
/// one can hand sensors to each other without re-pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct NetworkIdentity {
    pub pan: u16,
    pub short: u16,
    pub ext: u64,
}

impl std::fmt::Display for NetworkIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PAN {:04X} / {:04X} / {:016X}", self.pan, self.short, self.ext)
    }
}

/// Request payload for `OWS_SUB_NETWORK` (set): `[0x04, pan_le16, short_le16, ext_le64]`.
pub fn build_set_network(id: NetworkIdentity) -> Vec<u8> {
    let mut p = Vec::with_capacity(13);
    p.push(SUB_NETWORK);
    p.extend_from_slice(&id.pan.to_le_bytes());
    p.extend_from_slice(&id.short.to_le_bytes());
    p.extend_from_slice(&id.ext.to_le_bytes());
    p
}

/// `[0x04, status, pan_le16, short_le16, ext_le64]`
pub fn parse_network(p: &[u8]) -> Result<NetworkIdentity, String> {
    if p.len() < 14 || p[0] != SUB_NETWORK {
        return Err(format!("bad network reply: {:02x?}", p));
    }
    if p[1] != STATUS_OK {
        return Err(format!("network read refused (status {:02X})", p[1]));
    }
    Ok(NetworkIdentity {
        pan: u16::from_le_bytes([p[2], p[3]]),
        short: u16::from_le_bytes([p[4], p[5]]),
        ext: u64::from_le_bytes(p[6..14].try_into().unwrap()),
    })
}

/// What a gateway says about its firmware (`OWS_SUB_BUILD_INFO`, pages 0..2).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct BuildInfo {
    pub id: String,
    pub product: String,
    pub app: String,
    pub board: String,
    pub version: String,
}

const BUILD_INFO_MAGIC: u32 = 0x4253_574F; // "OWSB"

fn c_str(b: &[u8]) -> String {
    let end = b.iter().position(|c| *c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).to_string()
}

/// Pages are the `0x53F1` payloads (sub-ID included): 53, 55 and 27 bytes.
/// Page 2 (the rest of a long version string) is optional.
pub fn parse_build_info(p0: &[u8], p1: &[u8], p2: Option<&[u8]>) -> Result<BuildInfo, String> {
    let page = |p: &'_ [u8], len: usize| -> Option<Vec<u8>> {
        (p.len() == len && p[0] == SUB_BUILD_INFO).then(|| p[1..].to_vec())
    };
    let (p0, p1) = match (page(p0, 53), page(p1, 55)) {
        (Some(a), Some(b)) => (a, b),
        _ => return Err("bad build-info pages".into()),
    };
    if u32::from_le_bytes(p0[0..4].try_into().unwrap()) != BUILD_INFO_MAGIC || p0[4] != 1 || p0[8..16] != p1[..8] {
        return Err("build-info pages do not match".into());
    }
    let mut version = p1[32..54].to_vec();
    if let Some(p2) = p2.and_then(|p| page(p, 27)).filter(|p| p[..8] == p0[8..16]) {
        version.extend_from_slice(&p2[8..26]);
    }
    Ok(BuildInfo {
        id: p0[8..16].iter().map(|b| format!("{:02x}", b)).collect(),
        product: c_str(&p0[16..40]),
        app: c_str(&p0[40..52]),
        board: c_str(&p1[8..32]),
        version: c_str(&version),
    })
}

/// One entry of a gateway's sensor table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NvSensor {
    pub mac: String,
    pub short: u16,
    /// Sensor type byte, 0 when the gateway has not learned it.
    pub sensor_type: u8,
}

/// Request payload for `OWS_NV_CLEAR`: `[0x06, 0x01]`.
pub fn build_nv_clear() -> Vec<u8> {
    vec![SUB_NV, NV_CLEAR]
}

/// Reply to `OWS_NV_CLEAR`: `[0x06, 0x01, status]` → status.
pub fn parse_nv_clear(p: &[u8]) -> Result<u8, String> {
    if p.len() < 3 || p[0] != SUB_NV || p[1] != NV_CLEAR {
        return Err(format!("bad nv-clear reply: {:02x?}", p));
    }
    Ok(p[2])
}

/// Request payload for `OWS_NV_GET_SENSOR`.
pub fn build_get_sensor(index: u8) -> Vec<u8> {
    vec![SUB_NV, NV_GET_SENSOR, index]
}

/// Reply to `OWS_NV_GET_SENSOR`:
/// `[0x06, 0x04, status, count, index, sub_le16, mac8, short_le16, type]`.
/// Returns the table size and the entry (`None` once `index` is past the end).
pub fn parse_get_sensor(p: &[u8]) -> Result<(u8, u8, Option<NvSensor>), String> {
    if p.len() < 5 || p[0] != SUB_NV || p[1] != NV_GET_SENSOR {
        return Err(format!("bad get-sensor reply: {:02x?}", p));
    }
    let (count, index) = (p[3], p[4]);
    if p[2] != STATUS_OK {
        return Ok((count, index, None));
    }
    if p.len() < 18 {
        return Err(format!("short get-sensor reply: {:02x?}", p));
    }
    let mac = String::from_utf8(p[7..15].to_vec()).map_err(|_| "non-ASCII MAC in sensor table".to_string())?;
    Ok((count, index, Some(NvSensor { mac, short: u16::from_le_bytes([p[15], p[16]]), sensor_type: p[17] })))
}

/// Request payload for `OWS_NV_ADD_SENSOR`: `[0x06, 0x03, mac8, short_le16, type]`.
pub fn build_add_sensor(mac: &str, short: u16, sensor_type: u8) -> Result<Vec<u8>, String> {
    if mac.len() != 8 {
        return Err(format!("MAC {:?} is not 8 characters", mac));
    }
    let mut p = vec![SUB_NV, NV_ADD_SENSOR];
    p.extend_from_slice(mac.as_bytes());
    p.extend_from_slice(&short.to_le_bytes());
    p.push(sensor_type);
    Ok(p)
}

/// Reply to `OWS_NV_ADD_SENSOR`: `[0x06, 0x03, status, count]` → status.
pub fn parse_add_sensor(p: &[u8]) -> Result<u8, String> {
    if p.len() < 3 || p[0] != SUB_NV || p[1] != NV_ADD_SENSOR {
        return Err(format!("bad add-sensor reply: {:02x?}", p));
    }
    Ok(p[2])
}

/// Request payload for `OWS_SUB_ADDR_RANGE` (set).
pub fn build_addr_range(first: u16, last: u16) -> Vec<u8> {
    let mut p = vec![SUB_ADDR_RANGE];
    p.extend_from_slice(&first.to_le_bytes());
    p.extend_from_slice(&last.to_le_bytes());
    p
}

/// `[0x23, status, first_le16, last_le16]`
pub fn parse_addr_range(p: &[u8]) -> Result<(u8, u16, u16), String> {
    if p.len() < 6 || p[0] != SUB_ADDR_RANGE {
        return Err(format!("bad address-range reply: {:02x?}", p));
    }
    Ok((p[1], u16::from_le_bytes([p[2], p[3]]), u16::from_le_bytes([p[4], p[5]])))
}

/// `OWS_SUB_OVERHEARD`: `[0x20, short_le16, <the 0x5319 payload>]` → (short, 0x5319 payload).
pub fn parse_overheard(p: &[u8]) -> Result<(u16, &[u8]), String> {
    if p.len() < 3 || p[0] != SUB_OVERHEARD {
        return Err(format!("bad overheard report: {:02x?}", p));
    }
    Ok((u16::from_le_bytes([p[1], p[2]]), &p[3..]))
}

/// `OWS_SUB_OVERHEARD_SEALED`: `[0x21, short_le16, neg_rssi, <SL_FRAME | SL_HELLO>]`
/// → `(short, rssi_dbm, frame)`.
///
/// Sent by a roaming gateway when it overhears a secured (`SL_FRAME`) report or
/// session handshake (`SL_HELLO`, openwyzesense#164) from a sensor owned by
/// another gateway.
///
/// **Explicit MAC-addressing exception:** host-facing communication normally
/// identifies sensors by 8-byte ASCII MAC, never by short address. `0x21` is the
/// one unavoidable exception on the wire for `SL_FRAME`: the sensor's MAC lives
/// inside the `SL_FRAME` encrypted under its session with its owner, so a
/// non-owner gateway cannot decrypt it and forwards the 802.15.4 header's 16-bit
/// `short` address, measured RSSI (`-rssi`), and raw bytes (`SL_HELLO` carries
/// the plaintext 8-byte MAC directly). `Roaming::process()` resolves `short` to
/// the sensor's MAC via the roaming table when needed and consumes the event
/// internally (never forwarding a short-addressed event to MQTT or downstream
/// consumers).
pub fn parse_overheard_sealed(p: &[u8]) -> Result<(u16, i8, &[u8]), String> {
    if p.len() < 5 || p[0] != SUB_OVERHEARD_SEALED {
        return Err(format!("bad sealed overheard report: {:02x?}", p));
    }
    let short = u16::from_le_bytes([p[1], p[2]]);
    let rssi = -(p[3].min(127) as i8);
    Ok((short, rssi, &p[4..]))
}

/// Extracts the plaintext 32-bit big-endian session counter from an `SL_FRAME`
/// (`[0x4F, 0x04, len, ctr_be32(4), ct(len), tag(8)]`), if present.
pub fn sealed_frame_counter(sealed: &[u8]) -> Option<u32> {
    if sealed.len() >= 7 && sealed[0] == 0x4F && sealed[1] == 0x04 {
        Some(u32::from_be_bytes([sealed[3], sealed[4], sealed[5], sealed[6]]))
    } else {
        None
    }
}

/// Extracts `(mac, snonce_u64)` from an `SL_HELLO` frame
/// (`[0x4F, 0x02, mac(8), snonce(8), tag(8)]`, 26 bytes), if present.
pub fn sealed_hello_info(sealed: &[u8]) -> Option<(String, u64)> {
    if sealed.len() >= 26 && sealed[0] == 0x4F && sealed[1] == 0x02 {
        let mac = std::str::from_utf8(&sealed[2..10]).ok()?;
        if mac.len() == 8 && mac.bytes().all(|b| b.is_ascii_hexdigit()) {
            let snonce = u64::from_be_bytes([
                sealed[10], sealed[11], sealed[12], sealed[13], sealed[14], sealed[15], sealed[16], sealed[17],
            ]);
            return Some((mac.to_ascii_uppercase(), snonce));
        }
    }
    None
}

/// The address range a gateway gets right before it pairs: everything above
/// the highest short address any gateway in the network already uses, so the
/// new sensor cannot collide with one paired elsewhere.
pub fn pairing_range<'a>(shorts: impl IntoIterator<Item = &'a u16>) -> Option<(u16, u16)> {
    let max = shorts.into_iter().copied().filter(|s| *s <= ADDR_LAST).max().unwrap_or(0);
    let first = max.checked_add(1)?.max(ADDR_FIRST);
    (first <= ADDR_LAST).then_some((first, ADDR_LAST))
}

/// OpenWyzeSense slot image version (`major << 24 | minor << 16 | patch << 8 | commits`),
/// matching `openwyzesense/firmware/image_version.cmake` and the sensor's unsigned `>` check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub struct OwsVersion(pub u32);

impl OwsVersion {
    pub const fn new(major: u8, minor: u8, patch: u8, commits: u8) -> Self {
        Self(((major as u32) << 24) | ((minor as u32) << 16) | ((patch as u32) << 8) | (commits as u32))
    }

    pub const fn major(self) -> u8 {
        (self.0 >> 24) as u8
    }

    pub const fn minor(self) -> u8 {
        (self.0 >> 16) as u8
    }

    pub const fn patch(self) -> u8 {
        (self.0 >> 8) as u8
    }

    pub const fn commits(self) -> u8 {
        self.0 as u8
    }

    /// Parses `"v0.2.8"`, `"0.2.8"`, `"v0.2.8+3"`, `"v0.2.8-3-gabcdef"`, `"0.0.0+21"`,
    /// or `"v0.2.8-rc1"` (pre-release suffix is stripped to base `major.minor.patch.0`).
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim().strip_prefix("OWS ").unwrap_or(raw.trim());
        let s = s.strip_prefix("OpenWyzeSense ").unwrap_or(s);
        let s = s.strip_prefix('v').unwrap_or(s);
        // Strip trailing descriptive tokens (e.g. "v0.2.7 (ota_0)")
        let token = s.split_whitespace().next()?;
        let (base, commits) = if let Some((b, c)) = token.split_once('+') {
            (b, c.parse::<u8>().ok()?)
        } else if let Some((b, rest)) = token.split_once('-') {
            // git describe: "0.2.8-3-gabcdef" -> commits = 3; pre-release "0.2.8-rc1" -> commits = 0
            let first = rest.split('-').next().unwrap_or("");
            let c = first.parse::<u8>().unwrap_or(0);
            (b, c)
        } else {
            (token, 0)
        };
        let mut parts = base.split('.');
        let major: u8 = parts.next()?.parse().ok()?;
        let minor: u8 = parts.next()?.parse().ok()?;
        let patch: u8 = parts.next()?.parse().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self::new(major, minor, patch, commits))
    }

    /// Formats as `"v0.2.8"`, `"v0.2.8+3"`, or `"0.0.0+21"` for legacy commit-count builds.
    pub fn format_short(self) -> String {
        if self.major() == 0 && self.minor() == 0 && self.patch() == 0 {
            format!("0.0.0+{}", self.commits())
        } else if self.commits() == 0 {
            format!("v{}.{}.{}", self.major(), self.minor(), self.patch())
        } else {
            format!("v{}.{}.{}+{}", self.major(), self.minor(), self.patch(), self.commits())
        }
    }
}

impl std::fmt::Display for OwsVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.format_short())
    }
}

/// Canonical metadata for a known OpenWyzeSense hardware board.
///
/// Sensors and `.img` headers carry the compact 4-byte `CRC-32(firmware_name)`
/// (matching `BOARD_NAME` in `openwyzesense/firmware/boards/*/board_config.h`);
/// the host maps that CRC back to human-readable board/directory/product names
/// for storage layouts, UI display, and logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoardSpec {
    /// Exact `BOARD_NAME` string compiled into CC1310 firmware (hashed to `board_id`).
    pub firmware_name: &'static str,
    /// Directory / slug name used in manifests, paths, and logs (e.g. `"wyze_contact_v1"`).
    pub slug: &'static str,
    /// Short OTA board key used by sensor OTA workflows (e.g. `"contact-v1"`).
    pub short_name: Option<&'static str>,
    /// Canonical OpenWyzeSense product name (e.g. `"sensor-contact-v1"`).
    pub product: &'static str,
}

/// Known OpenWyzeSense boards (matching `openwyzesense/firmware/boards/*/board_config.h`).
pub const KNOWN_BOARDS: &[BoardSpec] = &[
    BoardSpec {
        firmware_name: "Wyze Sense v1 contact",
        slug: "wyze_contact_v1",
        short_name: Some("contact-v1"),
        product: "sensor-contact-v1",
    },
    BoardSpec {
        firmware_name: "Wyze Sense v1 motion",
        slug: "wyze_motion_v1",
        short_name: Some("motion-v1"),
        product: "sensor-motion-v1",
    },
    BoardSpec {
        firmware_name: "Wyze Sense v2 leak",
        slug: "wyze_leak",
        short_name: Some("leak-v2"),
        product: "sensor-leak-v2",
    },
    BoardSpec {
        firmware_name: "Wyze Sense v2 climate",
        slug: "wyze_climate",
        short_name: Some("climate-v2"),
        product: "sensor-climate-v2",
    },
    BoardSpec {
        firmware_name: "Wyze Sense v2 contact",
        slug: "wyze_contact_v2",
        short_name: Some("contact-v2"),
        product: "sensor-contact-v2",
    },
    BoardSpec {
        firmware_name: "Wyze Sense v2 motion",
        slug: "wyze_motion_v2",
        short_name: Some("motion-v2"),
        product: "sensor-motion-v2",
    },
    BoardSpec {
        firmware_name: "LAUNCHXL-CC1310",
        slug: "launchxl_cc1310",
        short_name: Some("launchpad"),
        product: "sensor-launchpad",
    },
    BoardSpec { firmware_name: "Wyze Sense dongle", slug: "wyze_dongle", short_name: None, product: "gateway-dongle" },
    BoardSpec { firmware_name: "host", slug: "host", short_name: None, product: "host" },
];

/// Raw IEEE CRC-32 used by OpenWyzeSense (`boot_board_id(BOARD_NAME)`).
pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// Looks up a known board by its `firmware_name`, `slug`, `short_name`, or `product`.
pub fn board_spec_by_name(name: &str) -> Option<&'static BoardSpec> {
    KNOWN_BOARDS.iter().find(|spec| {
        spec.firmware_name == name || spec.slug == name || spec.product == name || spec.short_name == Some(name)
    })
}

/// Looks up a known board by its 4-byte `board_id` (`CRC-32(BOARD_NAME)`).
pub fn board_spec_of(board_id: u32) -> Option<&'static BoardSpec> {
    KNOWN_BOARDS.iter().find(|spec| crc32_ieee(spec.firmware_name.as_bytes()) == board_id)
}

/// Computes the OpenWyzeSense `board_id` (`CRC-32(BOARD_NAME)`).
///
/// Accepts any known alias (`"Wyze Sense v1 contact"`, `"wyze_contact_v1"`,
/// `"contact-v1"`, `"sensor-contact-v1"`), falling back to raw `CRC-32(name)`
/// for unrecognized custom boards.
pub fn board_id_of(name: &str) -> u32 {
    let canonical = board_spec_by_name(name).map_or(name, |spec| spec.firmware_name);
    crc32_ieee(canonical.as_bytes())
}

/// Maps a known OpenWyzeSense `board_id` to its canonical slug/directory name
/// (e.g. `0x84892881` -> `Some("wyze_contact_v1")`).
pub fn board_name_of(board_id: u32) -> Option<&'static str> {
    board_spec_of(board_id).map(|spec| spec.slug)
}

/// Maps a known OpenWyzeSense `board_id` to its firmware display name
/// (e.g. `0x84892881` -> `Some("Wyze Sense v1 contact")`).
pub fn board_display_name_of(board_id: u32) -> Option<&'static str> {
    board_spec_of(board_id).map(|spec| spec.firmware_name)
}

/// Maps a known OpenWyzeSense `board_id` to its canonical product name
/// (e.g. `0x84892881` -> `Some("sensor-contact-v1")`).
pub fn product_of_board_id(board_id: u32) -> Option<&'static str> {
    board_spec_of(board_id).map(|spec| spec.product)
}

/// Maps an OpenWyzeSense board name, slug, or product to the short sensor OTA board key.
pub fn short_board_name(board_name: &str) -> Option<&'static str> {
    board_spec_by_name(board_name).and_then(|spec| spec.short_name)
}

/// Identity and firmware metadata reported by an OpenWyzeSense sensor (`APP_OWS_INFO` `0xC4`
/// forwarded by the gateway as `0x53F1` sub `0x24` `OWS_SUB_SENSOR_INFO`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SensorInfo {
    pub mac: String,
    pub schema: u8,
    /// Active OTA slot: `Some(0)` = Slot A, `Some(1)` = Slot B, `None` = single-image (not OTA-capable).
    pub slot: Option<u8>,
    /// Whether the running slot has confirmed itself (60 s + gateway ACK).
    pub confirmed: bool,
    pub gw_ours: bool,
    pub ota_window: bool,
    /// Bit 5 of `APP_OWS_INFO` flags: true when the sensor holds `SL_KEY` and uses AES-CCM `SL_FRAME` (#93).
    #[serde(default)]
    pub secured: bool,
    pub sensor_type: u8,
    /// Unsigned 32-bit image version (`OwsVersion`).
    pub version_u32: u32,
    /// Board ID (CRC-32 of board name, e.g. `board_id_of("wyze_contact_v1")`).
    pub board_id: u32,
    #[serde(default)]
    pub rssi: i8,
    /// Host UNIX timestamp (seconds) when this info packet was received.
    #[serde(default)]
    pub reported_at: u64,
}

impl SensorInfo {
    pub fn version(&self) -> OwsVersion {
        OwsVersion(self.version_u32)
    }

    pub fn version_string(&self) -> String {
        self.version().format_short()
    }

    pub fn board_name(&self) -> Option<&'static str> {
        board_name_of(self.board_id)
    }

    pub fn board_display_name(&self) -> Option<&'static str> {
        board_display_name_of(self.board_id)
    }

    pub fn product_name(&self) -> Option<&'static str> {
        product_of_board_id(self.board_id)
    }

    pub fn slot_label(&self) -> &'static str {
        match self.slot {
            Some(0) => "A",
            Some(1) => "B",
            _ => "single",
        }
    }
}

/// Parses `OWS_SUB_SENSOR_INFO` (`0x53F1` payload, 32 bytes):
/// `[0x24, time_be64(8), pt[0..22](22), rssi(1)]`
/// where `pt = [0xC4, mac(8), schema(1), flags(1), sensor_type(1), version_be32(4), board_id_be32(4), 0, 0]`.
pub fn parse_sensor_info(p: &[u8]) -> Result<SensorInfo, String> {
    if p.len() < 32 || p[0] != SUB_SENSOR_INFO {
        return Err(format!("bad sensor-info packet (len={}, sub={:?})", p.len(), p.first()));
    }
    let pt = &p[9..31];
    if pt[0] != 0xC4 {
        return Err(format!("unexpected sensor-info opcode 0x{:02X}", pt[0]));
    }
    let mac = String::from_utf8(pt[1..9].to_vec()).map_err(|_| "non-ASCII MAC in sensor-info".to_string())?;
    let schema = pt[9];
    let flags = pt[10];
    let slot = match flags & 0x03 {
        1 => Some(0),
        2 => Some(1),
        _ => None,
    };
    let confirmed = (flags & (1 << 2)) != 0;
    let gw_ours = (flags & (1 << 3)) != 0;
    let ota_window = (flags & (1 << 4)) != 0;
    let secured = (flags & (1 << 5)) != 0;
    let sensor_type = pt[11];
    let version_u32 = u32::from_be_bytes([pt[12], pt[13], pt[14], pt[15]]);
    let board_id = u32::from_be_bytes([pt[16], pt[17], pt[18], pt[19]]);
    let rssi = p[31] as i8;
    let reported_at = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    Ok(SensorInfo {
        mac,
        schema,
        slot,
        confirmed,
        gw_ours,
        ota_window,
        secured,
        sensor_type,
        version_u32,
        board_id,
        rssi,
        reported_at,
    })
}

/// Request payload for `OWS_SUB_REQ_SENSOR_INFO`: `[0x25, mac(8)]`.
/// Short addresses stay strictly inside the radio link layer and are never exposed to the host.
pub fn build_req_sensor_info(mac: &str) -> Result<Vec<u8>, String> {
    let up = mac.to_ascii_uppercase();
    if up.len() != 8 {
        return Err(format!("MAC {:?} is not 8 characters", mac));
    }
    let mut p = Vec::with_capacity(9);
    p.push(SUB_REQ_SENSOR_INFO);
    p.extend_from_slice(up.as_bytes());
    Ok(p)
}

/// Reply to `OWS_SUB_REQ_SENSOR_INFO`: `[0x25, status]`.
pub fn parse_req_sensor_info(p: &[u8]) -> Result<u8, String> {
    if p.len() < 2 || p[0] != SUB_REQ_SENSOR_INFO {
        return Err(format!("bad req-sensor-info reply: {:02x?}", p));
    }
    Ok(p[1])
}

/// Request payload for `OWS_SUB_PROVISION_KEY`: `[0x2A, mac(8)]`.
/// Instructs the gateway to derive `K_sensor` from its RAM `K_net` and queue `SL_KEY` for `mac`.
pub fn build_provision_key(mac: &str) -> Result<Vec<u8>, String> {
    let up = mac.to_ascii_uppercase();
    if up.len() != 8 {
        return Err(format!("MAC {:?} is not 8 characters", mac));
    }
    let mut p = Vec::with_capacity(9);
    p.push(SUB_PROVISION_KEY);
    p.extend_from_slice(up.as_bytes());
    Ok(p)
}

/// Reply to `OWS_SUB_PROVISION_KEY`: `[0x2A, status]`.
pub fn parse_provision_key(p: &[u8]) -> Result<u8, String> {
    if p.len() < 2 || p[0] != SUB_PROVISION_KEY {
        return Err(format!("bad provision-key reply: {:02x?}", p));
    }
    Ok(p[1])
}

/// Arbitrary debug payload uplink reported by an OpenWyzeSense sensor
/// (`APP_OWS_DEBUG` `0xC5`, forwarded by the gateway as `0x53F1` sub `0x26`).
/// Only emitted by sensors compiled with `OWS_BAT_DEBUG=1` (off by default).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SensorDebug {
    pub timestamp_ms: u64,
    pub mac: String,
    pub data: Vec<u8>,
    pub rssi: i8,
}

/// Parses `OWS_SUB_SENSOR_DEBUG` (`0x53F1` payload):
/// `[0x26, time_be64(8), mac(8), len(1), data(len), rssi(1)]`.
pub fn parse_sensor_debug(p: &[u8]) -> Result<SensorDebug, String> {
    if p.len() < 19 || p[0] != SUB_SENSOR_DEBUG {
        return Err(format!("bad sensor-debug packet (len={}, sub={:?})", p.len(), p.first()));
    }
    let len = p[17] as usize;
    if len > 18 || p.len() < 19 + len {
        return Err(format!("bad sensor-debug length {} in {} bytes", len, p.len()));
    }
    let timestamp_ms = u64::from_be_bytes(p[1..9].try_into().unwrap());
    let mac = String::from_utf8(p[9..17].to_vec()).map_err(|_| "non-ASCII MAC in sensor-debug".to_string())?;
    Ok(SensorDebug { timestamp_ms, mac, data: p[18..18 + len].to_vec(), rssi: p[18 + len] as i8 })
}

/// Parsed `OWS_SUB_SECLINK_DIAG` (`0x53F1 0x2C 0x01`) async event (23 bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeclinkDiagEvent {
    pub kind: u8,
    pub reason: u8,
    pub short_addr: u16,
    pub seq: u8,
    pub rssi: i8,
    pub mac: String,
    pub mac_missing: u16,
    pub mac_dups: u16,
    pub sl_missing: u16,
    pub extra: u8,
}

impl SeclinkDiagEvent {
    pub fn kind_name(&self) -> &'static str {
        match self.kind {
            DIAG_KIND_MAC_GAP => "MAC_GAP",
            DIAG_KIND_SL_GAP => "SL_GAP",
            DIAG_KIND_SL_HELLO => "SL_HELLO",
            DIAG_KIND_SL_SESSION => "SL_SESSION",
            DIAG_KIND_SL_RESYNC => "SL_RESYNC",
            DIAG_KIND_SL_FRAME_ERR => "SL_FRAME_ERR",
            DIAG_KIND_SEQ_RESET => "SEQ_RESET",
            _ => "UNKNOWN",
        }
    }

    pub fn reason_name(&self) -> &'static str {
        match (self.kind, self.reason) {
            (DIAG_KIND_SL_HELLO, 0) => "ok",
            (DIAG_KIND_SL_HELLO, 1) => "no_key",
            (DIAG_KIND_SL_HELLO, 2) => "unpaired",
            (DIAG_KIND_SL_HELLO, 3) => "bad_tag",
            (DIAG_KIND_SL_HELLO, 4) => "queue_full",
            (DIAG_KIND_SL_SESSION, 0) => "tx",
            (DIAG_KIND_SL_SESSION, 1) => "cleared",
            (DIAG_KIND_SL_SESSION, 2) => "exhausted",
            (DIAG_KIND_SL_RESYNC, 0) => "queued",
            (DIAG_KIND_SL_RESYNC, 1) => "tx",
            (DIAG_KIND_SL_FRAME_ERR, 0) => "no_session",
            (DIAG_KIND_SL_FRAME_ERR, 1) => "bad_open",
            (DIAG_KIND_SL_FRAME_ERR, 2) => "replay",
            _ => "none",
        }
    }
}

pub fn parse_seclink_diag_event(p: &[u8]) -> Result<SeclinkDiagEvent, String> {
    if p.len() < 23 || p[0] != SUB_SECLINK_DIAG || p[1] != DIAG_OP_EVENT {
        return Err(format!("bad seclink diag event: {:02x?}", p));
    }
    let raw_mac = &p[8..16];
    let mac =
        if raw_mac.iter().all(|&b| b == 0) { String::new() } else { String::from_utf8_lossy(raw_mac).to_string() };
    Ok(SeclinkDiagEvent {
        kind: p[2],
        reason: p[3],
        short_addr: u16::from_le_bytes([p[4], p[5]]),
        seq: p[6],
        rssi: p[7] as i8,
        mac,
        mac_missing: u16::from_le_bytes([p[16], p[17]]),
        mac_dups: u16::from_le_bytes([p[18], p[19]]),
        sl_missing: u16::from_le_bytes([p[20], p[21]]),
        extra: p[22],
    })
}

/// Parses `OWS_SUB_GW_BOOT`: `[0x27, reset_source(1), radio_ok(1)]`.
pub fn parse_gw_boot(p: &[u8]) -> Result<(u8, bool), String> {
    if p.len() < 3 || p[0] != SUB_GW_BOOT {
        return Err(format!("bad gw-boot packet: {:02x?}", p));
    }
    Ok((p[1], p[2] != 0))
}

/// Human-readable CC1310 reset source name for `OWS_SUB_GW_BOOT`.
pub fn reset_source_name(src: u8) -> &'static str {
    match src {
        0 => "PWR_ON",
        1 => "PIN_RESET",
        2 => "VDDS_LOSS",
        3 => "VDD_LOSS",
        4 => "VDDR_LOSS",
        5 => "CLK_LOSS",
        6 => "SYSRESET",
        7 => "WARMRESET_WDT",
        _ => "UNKNOWN",
    }
}

/// Request payload for `OWS_SUB_SENSOR_CMD` (`0x28`):
/// `[0x28, mac(8), seq, op, flags, len, data[0..len]]`.
pub fn build_sensor_cmd(mac: &str, seq: u8, op: u8, flags: u8, data: &[u8]) -> Result<Vec<u8>, String> {
    let up = mac.to_ascii_uppercase();
    if up.len() != 8 {
        return Err(format!("MAC {:?} is not 8 characters", mac));
    }
    if data.len() > CMD_MAX_DATA {
        return Err(format!("sensor cmd data length {} exceeds {}", data.len(), CMD_MAX_DATA));
    }
    let mut p = Vec::with_capacity(13 + data.len());
    p.push(SUB_SENSOR_CMD);
    p.extend_from_slice(up.as_bytes());
    p.push(seq);
    p.push(op);
    p.push(flags);
    p.push(data.len() as u8);
    p.extend_from_slice(data);
    Ok(p)
}

/// Reply to `OWS_SUB_SENSOR_CMD`: `[0x28, status]`.
pub fn parse_sensor_cmd_ack(p: &[u8]) -> Result<u8, String> {
    if p.len() < 2 || p[0] != SUB_SENSOR_CMD {
        return Err(format!("bad sensor-cmd reply: {:02x?}", p));
    }
    Ok(p[1])
}

/// Asynchronous response to an `APP_OWS_CMD` (`0xC6`) forwarded by the gateway
/// as `OWS_SUB_SENSOR_CMD_RSP` (`0x53F1` sub `0x29`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SensorCmdRsp {
    pub timestamp_ms: u64,
    pub mac: String,
    pub seq: u8,
    pub op: u8,
    pub status: u8,
    pub data: Vec<u8>,
    pub rssi: i8,
}

/// Parses `OWS_SUB_SENSOR_CMD_RSP` (`0x53F1` payload):
/// `[0x29, time_be64(8), mac(8), seq, op, status, len, data(len), rssi]`.
pub fn parse_sensor_cmd_rsp(p: &[u8]) -> Result<SensorCmdRsp, String> {
    if p.len() < 22 || p[0] != SUB_SENSOR_CMD_RSP {
        return Err(format!("bad sensor-cmd-rsp packet (len={}, sub={:?})", p.len(), p.first()));
    }
    let len = p[20] as usize;
    if len > CMD_ACK_MAX_DATA || p.len() < 22 + len {
        return Err(format!("bad sensor-cmd-rsp length {} in {} bytes", len, p.len()));
    }
    let timestamp_ms = u64::from_be_bytes(p[1..9].try_into().unwrap());
    let mac = String::from_utf8(p[9..17].to_vec()).map_err(|_| "non-ASCII MAC in sensor-cmd-rsp".to_string())?;
    Ok(SensorCmdRsp {
        timestamp_ms,
        mac,
        seq: p[17],
        op: p[18],
        status: p[19],
        data: p[21..21 + len].to_vec(),
        rssi: p[21 + len] as i8,
    })
}

/// Compact 1-byte header big-endian TLV value for `OWS_CMD_CFG_GET` / `CFG_SET`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "size", content = "value", rename_all = "snake_case")]
pub enum TlvValue {
    /// 0-byte entry: reset to board default (in SET) or unsupported (in GET/SET reply).
    Reset,
    U8(u8),
    U16(u16),
    U32(u32),
}

impl TlvValue {
    pub fn size_code(self) -> u8 {
        match self {
            TlvValue::Reset => 0,
            TlvValue::U8(_) => 1,
            TlvValue::U16(_) => 2,
            TlvValue::U32(_) => 3,
        }
    }

    pub fn encoded_len(self) -> usize {
        match self {
            TlvValue::Reset => 1,
            TlvValue::U8(_) => 2,
            TlvValue::U16(_) => 3,
            TlvValue::U32(_) => 5,
        }
    }

    pub fn as_u32(self) -> Option<u32> {
        match self {
            TlvValue::Reset => None,
            TlvValue::U8(v) => Some(v as u32),
            TlvValue::U16(v) => Some(v as u32),
            TlvValue::U32(v) => Some(v),
        }
    }
}

pub fn tlv_header(size_code: u8, param_id: u8) -> u8 {
    ((size_code & 0x03) << 6) | (param_id & 0x3F)
}

pub fn encode_tlv_entries(entries: &[(u8, TlvValue)]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    for &(id, val) in entries {
        if id >= 63 {
            return Err(format!("direct TLV param_id {} out of range (0..62)", id));
        }
        out.push(tlv_header(val.size_code(), id));
        match val {
            TlvValue::Reset => {}
            TlvValue::U8(v) => out.push(v),
            TlvValue::U16(v) => out.extend_from_slice(&v.to_be_bytes()),
            TlvValue::U32(v) => out.extend_from_slice(&v.to_be_bytes()),
        }
    }
    Ok(out)
}

pub fn decode_tlv_entries(buf: &[u8]) -> Result<Vec<(u8, TlvValue)>, String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < buf.len() {
        let hdr = buf[i];
        i += 1;
        if hdr == TLV_ESCAPE {
            if i + 2 > buf.len() {
                return Err("truncated escaped TLV header".into());
            }
            let len = buf[i + 1] as usize;
            i += 2;
            if i + len > buf.len() {
                return Err("truncated escaped TLV value".into());
            }
            i += len;
            continue;
        }
        let sz = hdr >> 6;
        let id = hdr & 0x3F;
        let val = match sz {
            0 => TlvValue::Reset,
            1 => {
                if i + 1 > buf.len() {
                    return Err(format!("truncated u8 TLV for param {}", id));
                }
                let v = buf[i];
                i += 1;
                TlvValue::U8(v)
            }
            2 => {
                if i + 2 > buf.len() {
                    return Err(format!("truncated u16 TLV for param {}", id));
                }
                let v = u16::from_be_bytes([buf[i], buf[i + 1]]);
                i += 2;
                TlvValue::U16(v)
            }
            3 => {
                if i + 4 > buf.len() {
                    return Err(format!("truncated u32 TLV for param {}", id));
                }
                let v = u32::from_be_bytes([buf[i], buf[i + 1], buf[i + 2], buf[i + 3]]);
                i += 4;
                TlvValue::U32(v)
            }
            _ => unreachable!(),
        };
        out.push((id, val));
    }
    Ok(out)
}

/// Metadata returned by `OWS_SUB_COREDUMP` `INFO` (`[0x2B, 0x00]`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct CoredumpInfo {
    pub version: u8,
    pub reason: u8,
    pub reset_source: u8,
    pub total_len: u32,
    pub sram_len: u32,
    pub sram_crc32: u32,
    pub uptime_ms: u32,
    pub build_id: String,
    pub sp: u32,
    pub pc: u32,
    pub lr: u32,
    pub cfsr: u32,
    pub hfsr: u32,
    pub rfc_cmdsta: u32,
}

pub fn coredump_reason_name(reason: u8) -> &'static str {
    match reason {
        0 => "NONE",
        1 => "WDT",
        2 => "FS_STUCK",
        3 => "RX_STOP_RX",
        4 => "RX_STOP_TX",
        5 => "TX_STUCK",
        6 => "RX_CHECK",
        7 => "HARDFAULT",
        8 => "SW",
        _ => "UNKNOWN",
    }
}

pub fn coredump_status_name(status: u8) -> &'static str {
    match status {
        COREDUMP_ST_OK => "OK",
        COREDUMP_ST_EMPTY => "EMPTY",
        COREDUMP_ST_THROTTLED => "THROTTLED",
        COREDUMP_ST_FAIL => "FAIL",
        COREDUMP_ST_RANGE => "RANGE",
        _ => "UNKNOWN",
    }
}

pub const COREDUMP_INFO_EMPTY: u8 = 0;
pub const COREDUMP_INFO_PRESENT: u8 = 1;
pub const COREDUMP_INFO_DIRTY: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoredumpInfoReply {
    Empty,
    Present(CoredumpInfo),
    Dirty,
}

pub fn build_coredump_info() -> Vec<u8> {
    vec![SUB_COREDUMP, COREDUMP_OP_INFO]
}

pub fn parse_coredump_info(p: &[u8]) -> Result<CoredumpInfoReply, String> {
    if p.len() < 3 || p[0] != SUB_COREDUMP || p[1] != COREDUMP_OP_INFO {
        return Err(format!("bad coredump info reply: {:02x?}", p));
    }
    if p[2] == COREDUMP_INFO_EMPTY {
        return Ok(CoredumpInfoReply::Empty);
    }
    if p[2] == COREDUMP_INFO_DIRTY {
        return Ok(CoredumpInfoReply::Dirty);
    }
    if p[2] != COREDUMP_INFO_PRESENT {
        return Err(format!("unknown coredump info state {}: {:02x?}", p[2], p));
    }
    if p.len() < 54 {
        return Err(format!("short coredump info reply ({} B): {:02x?}", p.len(), p));
    }
    let build_id = p[22..30].iter().map(|b| format!("{:02x}", b)).collect();
    Ok(CoredumpInfoReply::Present(CoredumpInfo {
        version: p[3],
        reason: p[4],
        reset_source: p[5],
        total_len: u32::from_be_bytes(p[6..10].try_into().unwrap()),
        sram_len: u32::from_be_bytes(p[10..14].try_into().unwrap()),
        sram_crc32: u32::from_be_bytes(p[14..18].try_into().unwrap()),
        uptime_ms: u32::from_be_bytes(p[18..22].try_into().unwrap()),
        build_id,
        sp: u32::from_be_bytes(p[30..34].try_into().unwrap()),
        pc: u32::from_be_bytes(p[34..38].try_into().unwrap()),
        lr: u32::from_be_bytes(p[38..42].try_into().unwrap()),
        cfsr: u32::from_be_bytes(p[42..46].try_into().unwrap()),
        hfsr: u32::from_be_bytes(p[46..50].try_into().unwrap()),
        rfc_cmdsta: u32::from_be_bytes(p[50..54].try_into().unwrap()),
    }))
}

pub fn build_coredump_read(offset: u32, len: u8) -> Vec<u8> {
    let mut p = Vec::with_capacity(7);
    p.push(SUB_COREDUMP);
    p.push(COREDUMP_OP_READ);
    p.extend_from_slice(&offset.to_be_bytes());
    p.push(len.min(COREDUMP_MAX_READ));
    p
}

/// Parses `[0x2B, 0x01, status(1), off_be32(4), data(...)]` -> `(status, offset, data)`.
pub fn parse_coredump_read(p: &[u8]) -> Result<(u8, u32, Vec<u8>), String> {
    if p.len() < 7 || p[0] != SUB_COREDUMP || p[1] != COREDUMP_OP_READ {
        return Err(format!("bad coredump read reply: {:02x?}", p));
    }
    let st = p[2];
    let off = u32::from_be_bytes(p[3..7].try_into().unwrap());
    Ok((st, off, p[7..].to_vec()))
}

pub fn build_coredump_clear(force: bool) -> Vec<u8> {
    vec![SUB_COREDUMP, COREDUMP_OP_CLEAR, u8::from(force)]
}

pub fn parse_coredump_clear(p: &[u8]) -> Result<u8, String> {
    if p.len() < 3 || p[0] != SUB_COREDUMP || p[1] != COREDUMP_OP_CLEAR {
        return Err(format!("bad coredump clear reply: {:02x?}", p));
    }
    Ok(p[2])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_reply() {
        let f = parse_flags(&[0x01, 0, 0, 0, 0x11, 0, 0, 0, 0x1F]).unwrap();
        assert_eq!(f, Flags { enabled: FLAG_ROAM | FLAG_DEDUP, supported: 0x1F });
        assert!(parse_flags(&[0x04, 0, 0, 0, 0, 0, 0, 0, 0]).is_err());
        assert!(parse_flags(&[0x01, 0, 0]).is_err());
    }

    #[test]
    fn network_reply() {
        let mut p = vec![0x04, 0x00, 0xFE, 0x65, 0x00, 0x00];
        p.extend_from_slice(&0x00124B00E2E0000Au64.to_le_bytes());
        let id = parse_network(&p).unwrap();
        assert_eq!(id, NetworkIdentity { pan: 0x65FE, short: 0, ext: 0x00124B00E2E0000A });
        p[1] = 0xE0;
        assert!(parse_network(&p).is_err());
    }

    #[test]
    fn get_sensor_reply() {
        let mut p = vec![0x06, 0x04, 0x00, 2, 1, 0x05, 0x00];
        p.extend_from_slice(b"77BD514D");
        p.extend_from_slice(&[0x34, 0x12, 0x0E]);
        let (count, index, s) = parse_get_sensor(&p).unwrap();
        assert_eq!((count, index), (2, 1));
        assert_eq!(s, Some(NvSensor { mac: "77BD514D".into(), short: 0x1234, sensor_type: 0x0E }));
        // past the end: [0x06, 0x04, refused, count, index]
        assert_eq!(parse_get_sensor(&[0x06, 0x04, 0xE0, 2, 2]).unwrap(), (2, 2, None));
    }

    #[test]
    fn add_sensor_round_trip() {
        let p = build_add_sensor("77BD514D", 0x4001, 0x0E).unwrap();
        assert_eq!(p[..2], [0x06, 0x03]);
        assert_eq!(&p[2..10], b"77BD514D");
        assert_eq!(p[10..], [0x01, 0x40, 0x0E]);
        assert!(build_add_sensor("short", 1, 1).is_err());
        assert_eq!(parse_add_sensor(&[0x06, 0x03, 0x00, 1]).unwrap(), 0);
    }

    #[test]
    fn addr_range() {
        assert_eq!(build_addr_range(0x4000, 0xFFFD), vec![0x23, 0x00, 0x40, 0xFD, 0xFF]);
        assert_eq!(parse_addr_range(&[0x23, 0, 0x00, 0x40, 0xFD, 0xFF]).unwrap(), (0, 0x4000, 0xFFFD));
    }

    #[test]
    fn overheard_report() {
        let (short, rest) = parse_overheard(&[0x20, 0x01, 0x40, 0xAA, 0xBB]).unwrap();
        assert_eq!(short, 0x4001);
        assert_eq!(rest, &[0xAA, 0xBB]);
        assert!(parse_overheard(&[0x01, 0, 0]).is_err());
    }

    #[test]
    fn overheard_sealed_report() {
        let (short, rssi, sealed) = parse_overheard_sealed(&[0x21, 0x01, 0x40, 74, 0xC0, 0x03, 0x10]).unwrap();
        assert_eq!(short, 0x4001);
        assert_eq!(rssi, -74);
        assert_eq!(sealed, &[0xC0, 0x03, 0x10]);
        // RSSI magnitude > 127 clamps safely to -127 instead of wrapping positive
        let (_, rssi_clamped, _) = parse_overheard_sealed(&[0x21, 0x01, 0x40, 200, 0xC0]).unwrap();
        assert_eq!(rssi_clamped, -127);
        assert!(parse_overheard_sealed(&[0x20, 0x01, 0x40, 74, 0xC0]).is_err());
        assert!(parse_overheard_sealed(&[0x21, 0x01, 0x40, 74]).is_err());

        // Plaintext SL_FRAME counter extraction: [0x4F, 0x04, len, ctr_be32(4), ...]
        assert_eq!(sealed_frame_counter(&[0x4F, 0x04, 0x10, 0x00, 0x00, 0x00, 0x2A, 0xAA]), Some(42));
        assert_eq!(sealed_frame_counter(&[0x4F, 0x04, 0x10, 0x00, 0x00, 0x00]), None);
        assert_eq!(sealed_frame_counter(&[0xC0, 0x03, 0x10, 0x00, 0x00, 0x00, 0x01]), None);

        // Plaintext SL_HELLO extraction: [0x4F, 0x02, mac(8), snonce(8), tag(8)]
        let mut hello = vec![0x4F, 0x02];
        hello.extend_from_slice(b"77fed830");
        hello.extend_from_slice(&0x0102_0304_0506_0708u64.to_be_bytes());
        hello.extend_from_slice(&[0xEE; 8]);
        assert_eq!(sealed_hello_info(&hello), Some(("77FED830".to_string(), 0x0102_0304_0506_0708)));
        assert_eq!(sealed_hello_info(&hello[..25]), None);
        assert_eq!(sealed_hello_info(&[0x4F; 26]), None);
    }

    #[test]
    fn pairing_range_is_above_every_used_address() {
        assert_eq!(pairing_range(&[]), Some((0x0001, 0xFFFD)));
        assert_eq!(pairing_range(&[0x0003, 0x4002, 0x0010]), Some((0x4003, 0xFFFD)));
        assert_eq!(pairing_range(&[0xFFFC]), Some((0xFFFD, 0xFFFD)));
        assert_eq!(pairing_range(&[0xFFFD]), None);
    }

    #[test]
    fn build_info_pages() {
        let id = [1u8, 2, 3, 4, 5, 6, 7, 8];
        let mut p0 = vec![SUB_BUILD_INFO];
        p0.extend_from_slice(&BUILD_INFO_MAGIC.to_le_bytes());
        p0.extend_from_slice(&[1, 0, 0, 0]);
        p0.extend_from_slice(&id);
        let mut product = b"OpenWyzeSense".to_vec();
        product.resize(24, 0);
        p0.extend_from_slice(&product);
        let mut app = b"gateway".to_vec();
        app.resize(12, 0);
        p0.extend_from_slice(&app);
        assert_eq!(p0.len(), 53);
        let mut p1 = vec![SUB_BUILD_INFO];
        p1.extend_from_slice(&id);
        let mut board = b"host".to_vec();
        board.resize(24, 0);
        p1.extend_from_slice(&board);
        let mut ver = b"0.0.0.47 V1.8 Gateway ".to_vec();
        ver.resize(22, 0);
        p1.extend_from_slice(&ver);
        assert_eq!(p1.len(), 55);
        let mut p2 = vec![SUB_BUILD_INFO];
        p2.extend_from_slice(&id);
        let mut rest = b"GW3U".to_vec();
        rest.resize(18, 0);
        p2.extend_from_slice(&rest);
        let info = parse_build_info(&p0, &p1, Some(&p2)).unwrap();
        assert_eq!(info.version, "0.0.0.47 V1.8 Gateway GW3U");
        assert_eq!(
            (info.product.as_str(), info.app.as_str(), info.board.as_str()),
            ("OpenWyzeSense", "gateway", "host")
        );
        assert_eq!(info.id, "0102030405060708");
        assert_eq!(parse_build_info(&p0, &p1, None).unwrap().version, "0.0.0.47 V1.8 Gateway ");
        p1[1] = 9;
        assert!(parse_build_info(&p0, &p1, None).is_err());
    }

    #[test]
    fn zero_mac() {
        assert!(is_zero_mac("\0\0\0\0\0\0\0\0"));
        assert!(is_zero_mac("00000000"));
        assert!(!is_zero_mac("77BD514D"));
    }

    #[test]
    fn ows_version_parse_and_order() {
        assert_eq!(OwsVersion::parse("v0.2.8"), Some(OwsVersion::new(0, 2, 8, 0)));
        assert_eq!(OwsVersion::parse("OWS v0.2.8+3"), Some(OwsVersion::new(0, 2, 8, 3)));
        assert_eq!(OwsVersion::parse("v0.2.7-4-gabcdef0"), Some(OwsVersion::new(0, 2, 7, 4)));
        assert_eq!(OwsVersion::parse("v0.2.8 (ota_0)"), Some(OwsVersion::new(0, 2, 8, 0)));
        assert_eq!(OwsVersion::new(0, 2, 8, 0).format_short(), "v0.2.8");
        assert_eq!(OwsVersion::new(0, 2, 8, 3).format_short(), "v0.2.8+3");
        assert_eq!(OwsVersion::new(0, 0, 0, 21).format_short(), "0.0.0+21");
        assert!(OwsVersion::new(0, 2, 8, 0) > OwsVersion::new(0, 2, 7, 255));
        assert!(OwsVersion::new(0, 2, 0, 0) > OwsVersion::new(0, 0, 0, 255));
    }

    #[test]
    fn board_id_matches_openwyzesense_firmware_names() {
        assert_eq!(board_id_of("Wyze Sense v1 contact"), 0x8489_2881);
        assert_eq!(board_id_of("wyze_contact_v1"), 0x8489_2881);
        assert_eq!(board_id_of("contact-v1"), 0x8489_2881);
        assert_eq!(board_id_of("sensor-contact-v1"), 0x8489_2881);
        assert_eq!(board_name_of(0x8489_2881), Some("wyze_contact_v1"));
        assert_eq!(board_display_name_of(0x8489_2881), Some("Wyze Sense v1 contact"));
        assert_eq!(product_of_board_id(0x8489_2881), Some("sensor-contact-v1"));

        assert_eq!(board_id_of("Wyze Sense v1 motion"), 0xC961_98DA);
        assert_eq!(board_id_of("wyze_motion_v1"), 0xC961_98DA);
        assert_eq!(board_name_of(0xC961_98DA), Some("wyze_motion_v1"));

        assert_eq!(board_id_of("Wyze Sense v2 leak"), 0xEA5F_8330);
        assert_eq!(board_id_of("wyze_leak"), 0xEA5F_8330);
        assert_eq!(board_id_of("leak-v2"), 0xEA5F_8330);
        assert_eq!(board_id_of("sensor-leak-v2"), 0xEA5F_8330);
        assert_eq!(board_name_of(0xEA5F_8330), Some("wyze_leak"));
        assert_eq!(product_of_board_id(0xEA5F_8330), Some("sensor-leak-v2"));
        assert_eq!(short_board_name("wyze_leak"), Some("leak-v2"));

        let climate_id = board_id_of("Wyze Sense v2 climate");
        assert_eq!(board_id_of("wyze_climate"), climate_id);
        assert_eq!(board_id_of("climate-v2"), climate_id);
        assert_eq!(board_id_of("sensor-climate-v2"), climate_id);
        assert_eq!(board_name_of(climate_id), Some("wyze_climate"));
        assert_eq!(product_of_board_id(climate_id), Some("sensor-climate-v2"));
        assert_eq!(short_board_name("wyze_climate"), Some("climate-v2"));

        assert_eq!(board_id_of("Wyze Sense v2 contact"), 0xBD04_1444);
        assert_eq!(board_id_of("wyze_contact_v2"), 0xBD04_1444);
        assert_eq!(board_id_of("contact-v2"), 0xBD04_1444);
        assert_eq!(board_id_of("sensor-contact-v2"), 0xBD04_1444);
        assert_eq!(board_name_of(0xBD04_1444), Some("wyze_contact_v2"));
        assert_eq!(product_of_board_id(0xBD04_1444), Some("sensor-contact-v2"));
        assert_eq!(short_board_name("wyze_contact_v2"), Some("contact-v2"));

        assert_eq!(board_id_of("Wyze Sense v2 motion"), 0x47EE_9F39);
        assert_eq!(board_id_of("wyze_motion_v2"), 0x47EE_9F39);
        assert_eq!(board_id_of("motion-v2"), 0x47EE_9F39);
        assert_eq!(board_id_of("sensor-motion-v2"), 0x47EE_9F39);
        assert_eq!(board_name_of(0x47EE_9F39), Some("wyze_motion_v2"));
        assert_eq!(product_of_board_id(0x47EE_9F39), Some("sensor-motion-v2"));
        assert_eq!(short_board_name("wyze_motion_v2"), Some("motion-v2"));

        assert_eq!(board_id_of("LAUNCHXL-CC1310"), 0x8A28_DA17);
        assert_eq!(board_id_of("launchxl_cc1310"), 0x8A28_DA17);
        assert_eq!(board_id_of("sensor-launchpad"), 0x8A28_DA17);
        assert_eq!(board_name_of(0x8A28_DA17), Some("launchxl_cc1310"));
        assert_eq!(short_board_name("launchxl_cc1310"), Some("launchpad"));

        assert_eq!(board_id_of("Wyze Sense dongle"), 0xAA02_6E9C);
        assert_eq!(board_id_of("wyze_dongle"), 0xAA02_6E9C);
        assert_eq!(board_name_of(0xAA02_6E9C), Some("wyze_dongle"));
    }

    #[test]
    fn sensor_info_parse_and_request() {
        let board_id = board_id_of("wyze_contact_v1");
        assert_eq!(board_id, 0x8489_2881);
        assert_eq!(board_name_of(board_id), Some("wyze_contact_v1"));
        let ver = OwsVersion::new(0, 2, 8, 0).0;
        let mut pkt = vec![SUB_SENSOR_INFO];
        pkt.extend_from_slice(&0u64.to_be_bytes());
        pkt.push(0xC4);
        pkt.extend_from_slice(b"777B42DF");
        pkt.push(0x01); // schema
        pkt.push(2 | (1 << 2) | (1 << 3)); // Slot B, confirmed, gw_ours
        pkt.push(0x01); // ContactV1
        pkt.extend_from_slice(&ver.to_be_bytes());
        pkt.extend_from_slice(&board_id.to_be_bytes());
        pkt.extend_from_slice(&[0, 0]);
        pkt.push((-58i8) as u8);
        assert_eq!(pkt.len(), 32);

        let info = parse_sensor_info(&pkt).unwrap();
        assert_eq!(info.mac, "777B42DF");
        assert_eq!(info.slot, Some(1));
        assert_eq!(info.slot_label(), "B");
        assert!(info.confirmed);
        assert!(info.gw_ours);
        assert!(!info.ota_window);
        assert_eq!(info.version_string(), "v0.2.8");
        assert_eq!(info.board_name(), Some("wyze_contact_v1"));
        assert_eq!(info.rssi, -58);

        let req = build_req_sensor_info("777b42df").unwrap();
        assert_eq!(req.len(), 9);
        assert_eq!(req[0], SUB_REQ_SENSOR_INFO);
        assert_eq!(&req[1..9], b"777B42DF");
        assert!(build_req_sensor_info("short").is_err());
        assert_eq!(parse_req_sensor_info(&[SUB_REQ_SENSOR_INFO, 0]).unwrap(), 0);
    }

    #[test]
    fn sensor_debug_and_gw_boot_parse() {
        let mut p = vec![SUB_SENSOR_DEBUG];
        p.extend_from_slice(&1_700_000_000_123u64.to_be_bytes());
        p.extend_from_slice(b"778C2962");
        let payload = [0x01u8, 0x0B, 0x0C, 0x09, 0xFE, 0x0A, 0x2D, 0x0B, 0x0C, 0x02, 0xAA, 16, 0x03];
        p.push(payload.len() as u8);
        p.extend_from_slice(&payload);
        p.push((-70i8) as u8);
        let dbg = parse_sensor_debug(&p).unwrap();
        assert_eq!(dbg.mac, "778C2962");
        assert_eq!(dbg.timestamp_ms, 1_700_000_000_123);
        assert_eq!(dbg.data, payload);
        assert_eq!(dbg.rssi, -70);

        assert_eq!(parse_gw_boot(&[SUB_GW_BOOT, 7, 1]).unwrap(), (7, true));
        assert_eq!(reset_source_name(7), "WARMRESET_WDT");
    }

    #[test]
    fn test_parse_seclink_diag_event() {
        let mut p = vec![SUB_SECLINK_DIAG, DIAG_OP_EVENT, DIAG_KIND_MAC_GAP, 0, 0x55, 0x00, 14, (-104i8) as u8];
        p.extend_from_slice(b"778B77D9");
        p.extend_from_slice(&7u16.to_le_bytes());
        p.extend_from_slice(&3u16.to_le_bytes());
        p.extend_from_slice(&2u16.to_le_bytes());
        p.push(4);
        let ev = parse_seclink_diag_event(&p).unwrap();
        assert_eq!(ev.kind_name(), "MAC_GAP");
        assert_eq!(ev.short_addr, 0x0055);
        assert_eq!(ev.seq, 14);
        assert_eq!(ev.rssi, -104);
        assert_eq!(ev.mac, "778B77D9");
        assert_eq!(ev.mac_missing, 7);
        assert_eq!(ev.mac_dups, 3);
        assert_eq!(ev.sl_missing, 2);
        assert_eq!(ev.extra, 4);

        let mut f = vec![SUB_SECLINK_DIAG, DIAG_OP_EVENT, DIAG_KIND_SL_FRAME_ERR, 2, 0x0F, 0x00, 245, (-91i8) as u8];
        f.extend_from_slice(b"777C1FCA");
        f.extend_from_slice(&0u16.to_le_bytes());
        f.extend_from_slice(&2u16.to_le_bytes());
        f.extend_from_slice(&0u16.to_le_bytes());
        f.push(0);
        let ev_replay = parse_seclink_diag_event(&f).unwrap();
        assert_eq!(ev_replay.kind_name(), "SL_FRAME_ERR");
        assert_eq!(ev_replay.reason_name(), "replay");
        f[3] = 1;
        assert_eq!(parse_seclink_diag_event(&f).unwrap().reason_name(), "bad_open");
        f[3] = 0;
        assert_eq!(parse_seclink_diag_event(&f).unwrap().reason_name(), "no_session");
    }

    #[test]
    fn coredump_roundtrip_and_crc() {
        assert_eq!(build_coredump_info(), vec![SUB_COREDUMP, COREDUMP_OP_INFO]);
        assert_eq!(parse_coredump_info(&[SUB_COREDUMP, COREDUMP_OP_INFO, 0]).unwrap(), CoredumpInfoReply::Empty);
        assert_eq!(parse_coredump_info(&[SUB_COREDUMP, COREDUMP_OP_INFO, 2]).unwrap(), CoredumpInfoReply::Dirty);

        let sram = vec![0xA5u8; COREDUMP_SRAM_LEN];
        let crc = crc32_ieee(&sram);
        let mut p = vec![SUB_COREDUMP, COREDUMP_OP_INFO, 1, 1, 5, 7];
        p.extend_from_slice(&(COREDUMP_TOTAL_LEN as u32).to_be_bytes());
        p.extend_from_slice(&(COREDUMP_SRAM_LEN as u32).to_be_bytes());
        p.extend_from_slice(&crc.to_be_bytes());
        p.extend_from_slice(&123_456u32.to_be_bytes());
        p.extend_from_slice(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88]);
        p.extend_from_slice(&0x2000_4F00u32.to_be_bytes()); // sp
        p.extend_from_slice(&0x0000_1234u32.to_be_bytes()); // pc
        p.extend_from_slice(&0x0000_5678u32.to_be_bytes()); // lr
        p.extend_from_slice(&0x0000_0000u32.to_be_bytes()); // cfsr
        p.extend_from_slice(&0x4000_0000u32.to_be_bytes()); // hfsr
        p.extend_from_slice(&0x0000_00FEu32.to_be_bytes()); // rfc_cmdsta
        assert_eq!(p.len(), 54);

        let CoredumpInfoReply::Present(info) = parse_coredump_info(&p).unwrap() else {
            panic!("expected Present");
        };
        assert_eq!(info.version, 1);
        assert_eq!(info.reason, 5);
        assert_eq!(coredump_reason_name(info.reason), "TX_STUCK");
        assert_eq!(info.sram_crc32, crc);
        assert_eq!(info.build_id, "1122334455667788");
        assert_eq!(info.sp, 0x2000_4F00);
        assert_eq!(info.pc, 0x1234);
        assert_eq!(info.lr, 0x5678);
        assert_eq!(info.rfc_cmdsta, 0xFE);

        let req = build_coredump_read(160, 64);
        assert_eq!(req, vec![SUB_COREDUMP, COREDUMP_OP_READ, 0, 0, 0, 160, COREDUMP_MAX_READ]);
        let mut rsp = vec![SUB_COREDUMP, COREDUMP_OP_READ, COREDUMP_ST_OK, 0, 0, 0, 160];
        rsp.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let (st, off, data) = parse_coredump_read(&rsp).unwrap();
        assert_eq!((st, off, data), (COREDUMP_ST_OK, 160, vec![0xDE, 0xAD, 0xBE, 0xEF]));

        assert_eq!(build_coredump_clear(false), vec![SUB_COREDUMP, COREDUMP_OP_CLEAR, 0]);
        assert_eq!(parse_coredump_clear(&[SUB_COREDUMP, COREDUMP_OP_CLEAR, COREDUMP_ST_THROTTLED]).unwrap(), 2);
        assert_eq!(coredump_status_name(COREDUMP_ST_THROTTLED), "THROTTLED");
    }
}
