use std::{collections::HashSet, fs, io::Read, path::Path};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat};
use md5::Md5;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    compute::read_pbf_header,
    format::{is_region, normalize_timestamp, validate_coverage},
    storage::atomic_write,
};

const MAX_SEQUENCE: u64 = 9_007_199_254_740_991;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum SourceProvider {
    #[serde(rename = "geofabrik")]
    Geofabrik,
    #[serde(rename = "osm-fr")]
    OsmFrance,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SourceIdentity {
    pub provider: SourceProvider,
    pub replication_url: String,
}

impl SourceIdentity {
    pub fn from_replication_url(value: &str) -> Result<Self> {
        let replication_url = replication_url(value)?;
        let provider = if replication_url.starts_with("https://download.geofabrik.de/") {
            SourceProvider::Geofabrik
        } else {
            SourceProvider::OsmFrance
        };
        let identity = Self {
            provider,
            replication_url,
        };
        identity.validate()?;
        Ok(identity)
    }

    pub fn validate(&self) -> Result<()> {
        let canonical = replication_url(&self.replication_url)?;
        let valid_path = match self.provider {
            SourceProvider::Geofabrik => canonical
                .strip_prefix("https://download.geofabrik.de/")
                .and_then(|path| path.strip_suffix("-updates"))
                .is_some_and(valid_extract),
            SourceProvider::OsmFrance => canonical
                .strip_prefix("https://download.openstreetmap.fr/replication/")
                .and_then(|path| path.strip_suffix("/minute"))
                .is_some_and(valid_osm_france_extract),
        };
        ensure!(
            canonical == self.replication_url && valid_path,
            "Source identity does not match its canonical replication URL"
        );
        Ok(())
    }

    pub fn source_url(&self) -> Result<String> {
        self.validate()?;
        Ok(match self.provider {
            SourceProvider::Geofabrik => geofabrik_source_url(
                self.replication_url
                    .strip_prefix("https://download.geofabrik.de/")
                    .and_then(|path| path.strip_suffix("-updates"))
                    .context("Invalid Geofabrik source identity")?,
            ),
            SourceProvider::OsmFrance => format!(
                "https://download.openstreetmap.fr/extracts/{}.osm.pbf",
                self.replication_url
                    .strip_prefix("https://download.openstreetmap.fr/replication/")
                    .context("Invalid OSM France source identity")?
                    .strip_suffix("/minute")
                    .context("Invalid OSM France source identity")?
            ),
        })
    }

    pub fn checksum_url(&self) -> Result<String> {
        Ok(format!("{}.md5", self.source_url()?))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FallbackSource {
    pub region: String,
    pub geofabrik_extract: String,
    pub osm_france_extract: String,
    pub coverage: Value,
}

impl FallbackSource {
    pub fn identity(&self) -> SourceIdentity {
        SourceIdentity {
            provider: SourceProvider::OsmFrance,
            replication_url: format!(
                "https://download.openstreetmap.fr/replication/{}/minute",
                self.osm_france_extract
            ),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Region {
    pub id: String,
    pub extract: String,
}

impl Region {
    pub fn source_url(&self) -> String {
        geofabrik_source_url(&self.extract)
    }

    pub fn updates_url(&self) -> String {
        format!("https://download.geofabrik.de/{}-updates", self.extract)
    }
}

// Since 2026-12 Geofabrik serves `{extract}/{leaf}-latest.osm.pbf` and `{extract}/updates`.
// Source identities keep the older `{extract}-updates` spelling: R2 manifests, index metadata
// and osm-worker compare it as a key. Only downloads use the directory layout.
fn geofabrik_source_url(extract: &str) -> String {
    let leaf = extract.rsplit('/').next().unwrap_or(extract);
    format!("https://download.geofabrik.de/{extract}/{leaf}-latest.osm.pbf")
}

pub fn replication_fetch_url(identity: &str) -> String {
    match identity
        .strip_prefix("https://download.geofabrik.de/")
        .and_then(|path| path.strip_suffix("-updates"))
    {
        Some(extract) => format!("https://download.geofabrik.de/{extract}/updates"),
        None => identity.to_owned(),
    }
}

fn catalog_extract(pbf: &str) -> Option<&str> {
    let (extract, leaf) = pbf
        .strip_prefix("https://download.geofabrik.de/")?
        .strip_suffix("-latest.osm.pbf")?
        .rsplit_once('/')?;
    (extract.rsplit('/').next() == Some(leaf)).then_some(extract)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationState {
    pub sequence: u64,
    pub timestamp: String,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub timestamp: String,
    pub sequence: u64,
    pub sha256: String,
    pub replication_url: String,
}

fn lower_digit(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

pub(crate) fn valid_extract(extract: &str) -> bool {
    extract.len() <= 512
        && extract.split('/').all(|part| {
            !part.is_empty() && part.bytes().all(|byte| lower_digit(byte) || byte == b'-')
        })
}

fn valid_osm_france_extract(extract: &str) -> bool {
    extract.len() <= 512
        && extract.split('/').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| lower_digit(byte) || matches!(byte, b'-' | b'_'))
        })
}

pub fn fallback_sources(path: &Path, regions: &[Region]) -> Result<Vec<FallbackSource>> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Configuration {
        regions: Vec<FallbackSource>,
    }
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let config: Configuration = serde_json::from_slice(&bytes)?;
    let mut ids = HashSet::new();
    let mut extracts = HashSet::new();
    for source in &config.regions {
        ensure!(
            is_region(&source.region)
                && ids.insert(&source.region)
                && regions.iter().any(|region| {
                    region.id == source.region && region.extract == source.geofabrik_extract
                }),
            "Fallback source does not match a unique configured region"
        );
        ensure!(
            valid_extract(&source.geofabrik_extract)
                && valid_osm_france_extract(&source.osm_france_extract)
                && extracts.insert(&source.osm_france_extract),
            "Invalid or duplicate fallback extract path"
        );
        validate_coverage(&source.coverage)?;
    }
    Ok(config.regions)
}

pub fn fallback_for<'a>(
    sources: &'a [FallbackSource],
    region: &Region,
) -> Option<&'a FallbackSource> {
    sources
        .iter()
        .find(|source| source.region == region.id && source.geofabrik_extract == region.extract)
}

pub fn prepare_fallback(source: &FallbackSource, output: &Path) -> Result<()> {
    ensure!(
        is_region(&source.region)
            && valid_extract(&source.geofabrik_extract)
            && valid_osm_france_extract(&source.osm_france_extract),
        "Invalid fallback source"
    );
    validate_coverage(&source.coverage)?;
    let identity = source.identity();
    let url = identity.source_url()?;
    fs::create_dir_all(output)?;
    atomic_write(
        &output.join("coverage.json"),
        &serde_json::to_vec(&source.coverage)?,
    )?;
    atomic_write(&output.join("source.url"), format!("{url}\n").as_bytes())?;
    atomic_write(
        &output.join("updates.url"),
        format!("{}\n", identity.replication_url).as_bytes(),
    )?;
    Ok(())
}

pub fn regions(path: &Path) -> Result<Vec<Region>> {
    #[derive(Deserialize)]
    struct Configuration {
        regions: Vec<Region>,
    }
    let config: Configuration = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(
        (1..=256).contains(&config.regions.len()),
        "Configure between 1 and 256 regional jobs"
    );
    let mut ids = HashSet::new();
    let mut extracts = HashSet::new();
    for entry in &config.regions {
        ensure!(
            is_region(&entry.id) && ids.insert(&entry.id),
            "Invalid or duplicate region id"
        );
        ensure!(
            valid_extract(&entry.extract),
            "Invalid extract path: {}",
            entry.extract
        );
        ensure!(
            extracts.insert(&entry.extract),
            "Duplicate extract: {}",
            entry.extract
        );
    }
    Ok(config.regions)
}

pub fn write_regions(path: &Path, entries: &[Region]) -> Result<()> {
    ensure!(
        (1..=256).contains(&entries.len()),
        "Configure between 1 and 256 regional jobs"
    );
    let mut sorted = entries.to_vec();
    sorted.sort_by(|first, second| first.id.cmp(&second.id));
    let mut ids = HashSet::new();
    let mut extracts = HashSet::new();
    let mut lines = Vec::with_capacity(sorted.len());
    for entry in &sorted {
        ensure!(
            is_region(&entry.id) && ids.insert(&entry.id),
            "Invalid or duplicate region id"
        );
        ensure!(
            valid_extract(&entry.extract),
            "Invalid extract path: {}",
            entry.extract
        );
        ensure!(
            extracts.insert(&entry.extract),
            "Duplicate extract: {}",
            entry.extract
        );
        lines.push(format!("    {}", serde_json::to_string(entry)?));
    }
    let payload = format!("{{\n  \"regions\": [\n{}\n  ]\n}}\n", lines.join(",\n"));
    atomic_write(path, payload.as_bytes())
}

fn special_extract_countries(extract: &str) -> &'static [&'static str] {
    match extract {
        "asia/gcc-states" => &["AE", "BH", "KW", "OM", "QA", "SA"],
        "asia/malaysia-singapore-brunei" => &["BN", "MY", "SG"],
        "asia/israel-and-palestine" => &["IL", "PS"],
        "africa/senegal-and-gambia" => &["GM", "SN"],
        "central-america/haiti-and-domrep" => &["DO", "HT"],
        "europe/guernsey-jersey" => &["GG", "JE"],
        "europe/ireland-and-northern-ireland" => &["IE"],
        "asia/china/hong-kong" => &["HK"],
        "asia/china/macau" => &["MO"],
        "europe/kosovo" => &["XK"],
        "europe/isle-of-man" => &["IM"],
        "europe/france/guadeloupe" => &["BL", "GP", "MF"],
        "europe/france/guyane" => &["GF"],
        "europe/france/martinique" => &["MQ"],
        "europe/france/mayotte" => &["YT"],
        "europe/france/reunion" => &["RE"],
        "australia-oceania/australia/christmas-island" => &["CX"],
        "australia-oceania/australia/cocos-islands" => &["CC"],
        "australia-oceania/australia/heard-mcdonald" => &["HM"],
        "australia-oceania/australia/norfolk-island" => &["NF"],
        "australia-oceania/polynesie-francaise" => &["PF"],
        "australia-oceania/wallis-et-futuna" => &["WF"],
        "australia-oceania/tokelau" => &["TK"],
        "australia-oceania/pitcairn-islands" => &["PN"],
        "australia-oceania/american-oceania" => &["AS", "GU", "MP", "UM"],
        _ => &[],
    }
}

fn special_country_region(country: &str) -> Option<Region> {
    let (id, extract) = match country {
        "AE" | "BH" | "KW" | "OM" | "QA" | "SA" => ("gcc", "asia/gcc-states"),
        "BN" | "MY" | "SG" => ("my-sg-bn", "asia/malaysia-singapore-brunei"),
        "IL" | "PS" => ("il-ps", "asia/israel-and-palestine"),
        "GM" | "SN" => ("sn-gm", "africa/senegal-and-gambia"),
        "DO" | "HT" => ("ht-do", "central-america/haiti-and-domrep"),
        "GG" | "JE" => ("eu-guernsey-jersey", "europe/guernsey-jersey"),
        "IE" => (
            "eu-ireland-and-northern-ireland",
            "europe/ireland-and-northern-ireland",
        ),
        "HK" => ("cn-hong-kong", "asia/china/hong-kong"),
        "MO" => ("cn-macau", "asia/china/macau"),
        "XK" => ("eu-kosovo", "europe/kosovo"),
        "IM" => ("eu-isle-of-man", "europe/isle-of-man"),
        "BL" | "GP" | "MF" => ("eu-france-guadeloupe", "europe/france/guadeloupe"),
        "GF" => ("eu-france-guyane", "europe/france/guyane"),
        "MQ" => ("eu-france-martinique", "europe/france/martinique"),
        "YT" => ("eu-france-mayotte", "europe/france/mayotte"),
        "RE" => ("eu-france-reunion", "europe/france/reunion"),
        "CX" => (
            "au-christmas-island",
            "australia-oceania/australia/christmas-island",
        ),
        "CC" => (
            "au-cocos-islands",
            "australia-oceania/australia/cocos-islands",
        ),
        "HM" => (
            "au-heard-mcdonald",
            "australia-oceania/australia/heard-mcdonald",
        ),
        "NF" => (
            "au-norfolk-island",
            "australia-oceania/australia/norfolk-island",
        ),
        "PF" => ("pf", "australia-oceania/polynesie-francaise"),
        "WF" => ("wf", "australia-oceania/wallis-et-futuna"),
        "TK" => ("tk", "australia-oceania/tokelau"),
        "PN" => ("pn", "australia-oceania/pitcairn-islands"),
        "AS" | "GU" | "MP" | "UM" => ("american-oceania", "australia-oceania/american-oceania"),
        "VU" => ("vu", "australia-oceania/vanuatu"),
        "MH" => ("mh", "australia-oceania/marshall-islands"),
        _ => return None,
    };
    Some(Region {
        id: id.into(),
        extract: extract.into(),
    })
}

pub fn resolve_missing_countries(
    configured: &[Region],
    catalog_bytes: &[u8],
    countries: &[String],
) -> Result<Vec<Region>> {
    let catalog: Value = serde_json::from_slice(catalog_bytes)?;
    let features = catalog["features"]
        .as_array()
        .context("Invalid Geofabrik catalog")?;
    let mut covered = HashSet::new();
    for entry in configured {
        for code in special_extract_countries(&entry.extract) {
            covered.insert((*code).to_owned());
        }
    }
    let mut catalog_by_iso = std::collections::BTreeMap::new();
    for feature in features {
        let Some(pbf) = feature["properties"]["urls"]["pbf"].as_str() else {
            continue;
        };
        let Some(extract) = catalog_extract(pbf) else {
            continue;
        };
        if !valid_extract(extract) || !special_extract_countries(extract).is_empty() {
            continue;
        }
        if matches!(extract, "australia-oceania/ile-de-clipperton") {
            continue;
        }
        let Some(codes) = feature["properties"]["iso3166-1:alpha2"].as_array() else {
            continue;
        };
        let prefix = format!("{extract}/");
        let is_configured = configured.iter().any(|entry| {
            entry.extract == extract
                || (extract != "asia/china" && entry.extract.starts_with(&prefix))
        });
        for code in codes.iter().filter_map(Value::as_str) {
            if is_configured {
                covered.insert(code.to_owned());
            }
            if codes.len() == 1 {
                catalog_by_iso
                    .entry(code.to_owned())
                    .or_insert_with(|| extract.to_owned());
            }
        }
    }
    let mut existing_ids: HashSet<String> =
        configured.iter().map(|entry| entry.id.clone()).collect();
    let mut existing_extracts: HashSet<String> = configured
        .iter()
        .map(|entry| entry.extract.clone())
        .collect();
    let mut added = Vec::new();
    for raw in countries {
        let code = raw.trim().to_ascii_uppercase();
        if matches!(code.as_str(), "" | "CN" | "RU" | "XX") {
            continue;
        }
        ensure!(
            code.len() == 2 && code.bytes().all(|byte| byte.is_ascii_uppercase()),
            "Invalid ISO 3166-1 alpha-2 country code: {raw}"
        );
        if covered.contains(&code) {
            continue;
        }
        let candidate = if let Some(region) = special_country_region(&code) {
            region
        } else {
            let Some(extract) = catalog_by_iso.get(&code).cloned() else {
                crate::progress::message(&format!(
                    "Country {code} has no Geofabrik extract mapping; skipped"
                ));
                continue;
            };
            let preferred_id = code.to_ascii_lowercase();
            let id = if !existing_ids.contains(&preferred_id) {
                preferred_id
            } else {
                extract
                    .rsplit('/')
                    .next()
                    .context("Invalid extract path")?
                    .to_owned()
            };
            Region { id, extract }
        };
        covered.insert(code);
        for extra in special_extract_countries(&candidate.extract) {
            covered.insert((*extra).to_owned());
        }
        if existing_extracts.insert(candidate.extract.clone()) {
            ensure!(
                existing_ids.insert(candidate.id.clone()),
                "Duplicate region id {} while resolving new countries",
                candidate.id
            );
            added.push(candidate);
        }
    }
    added.sort_by(|first, second| first.id.cmp(&second.id));
    Ok(added)
}

fn catalog_entry(entry: &Region, bytes: &[u8]) -> Result<(Value, String)> {
    let catalog: Value = serde_json::from_slice(bytes)?;
    let features = catalog["features"]
        .as_array()
        .context("Invalid Geofabrik catalog")?;
    let url = entry.source_url();
    let matches: Vec<_> = features
        .iter()
        .filter(|feature| feature["properties"]["urls"]["pbf"].as_str() == Some(url.as_str()))
        .collect();
    ensure!(
        matches.len() == 1,
        "Source or coverage not present in the Geofabrik catalog"
    );
    let feature = matches[0];
    ensure!(
        matches!(
            feature["geometry"]["type"].as_str(),
            Some("Polygon" | "MultiPolygon")
        ),
        "Source or coverage not present in the Geofabrik catalog"
    );
    let updates = replication_url(
        feature["properties"]["urls"]["updates"]
            .as_str()
            .context("Missing regional replication URL")?,
    )?;
    ensure!(
        updates == entry.updates_url(),
        "Catalog replication URL does not match the configured extract"
    );
    validate_coverage(&feature["geometry"])?;
    Ok((feature.clone(), updates))
}

pub fn prepare(entry: &Region, index: &Path, output: &Path) -> Result<()> {
    let url = entry.source_url();
    let (feature, updates) = catalog_entry(entry, &fs::read(index)?).map_err(|error| {
        anyhow::Error::new(crate::network::Transient(format!(
            "Geofabrik catalog entry for {} is invalid: {error:#}",
            entry.id
        )))
        .context(crate::network::SourceFailure)
    })?;
    fs::create_dir_all(output)?;
    atomic_write(
        &output.join("coverage.json"),
        &serde_json::to_vec(&feature["geometry"])?,
    )?;
    atomic_write(&output.join("source.url"), format!("{url}\n").as_bytes())?;
    atomic_write(
        &output.join("source-catalog.json"),
        &serde_json::to_vec_pretty(&feature["properties"])?,
    )?;
    atomic_write(
        &output.join("updates.url"),
        format!("{updates}\n").as_bytes(),
    )?;
    Ok(())
}

pub fn replication_url(value: &str) -> Result<String> {
    if let Some(raw_path) = value
        .strip_prefix("https://download.openstreetmap.fr")
        .or_else(|| value.strip_prefix("http://download.openstreetmap.fr"))
    {
        ensure!(
            raw_path.starts_with('/')
                && raw_path.split('/').all(|part| {
                    part == "."
                        || part
                            .bytes()
                            .all(|byte| lower_digit(byte) || matches!(byte, b'-' | b'_'))
                }),
            "Invalid OSM France replication URL"
        );
        let path = raw_path
            .split('/')
            .filter(|part| *part != ".")
            .collect::<Vec<_>>()
            .join("/");
        let path = path.trim_end_matches('/');
        let extract = path
            .strip_prefix("/replication/")
            .and_then(|path| path.strip_suffix("/minute"))
            .context("Invalid OSM France replication URL")?;
        ensure!(
            valid_osm_france_extract(extract),
            "Invalid OSM France replication URL"
        );
        return Ok(format!("https://download.openstreetmap.fr{path}"));
    }
    let raw_path = value
        .strip_prefix("https://download.geofabrik.de")
        .or_else(|| value.strip_prefix("http://download.geofabrik.de"))
        .context("Invalid Geofabrik replication URL")?;
    ensure!(
        raw_path.starts_with('/')
            && raw_path
                .bytes()
                .all(|byte| lower_digit(byte) || matches!(byte, b'/' | b'-')),
        "Invalid Geofabrik replication URL"
    );
    let url = reqwest::Url::parse(value).context("Invalid Geofabrik replication URL")?;
    let path = url.path().trim_end_matches('/');
    let path = match path.strip_suffix("/updates") {
        Some(extract) => format!("{extract}-updates"),
        None => path.to_owned(),
    };
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host_str() == Some("download.geofabrik.de")
            && url.username().is_empty()
            && url.password().is_none()
            && url.port().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && path.starts_with('/')
            && path.len() > "-updates".len() + 1
            && path.ends_with("-updates")
            && path
                .bytes()
                .all(|byte| lower_digit(byte) || matches!(byte, b'/' | b'-')),
        "Invalid Geofabrik replication URL"
    );
    Ok(format!("https://download.geofabrik.de{path}"))
}

pub fn replication_state(value: &str) -> Result<ReplicationState> {
    parse_replication_state(value).map_err(|error| {
        crate::network::Transient(format!("Invalid replication state: {error:#}")).into()
    })
}

fn parse_replication_state(value: &str) -> Result<ReplicationState> {
    let mut fields = std::collections::HashMap::new();
    for line in value
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let (key, content) = line
            .split_once('=')
            .context("Malformed replication state")?;
        ensure!(
            fields.insert(key, content.replace("\\:", ":")).is_none(),
            "Malformed replication state"
        );
    }
    let sequence = fields
        .get("sequenceNumber")
        .context("Invalid replication state sequence")?;
    ensure!(
        !sequence.is_empty() && sequence.bytes().all(|byte| byte.is_ascii_digit()),
        "Invalid replication state sequence"
    );
    let sequence = sequence.parse::<u64>()?;
    ensure!(
        sequence <= MAX_SEQUENCE,
        "Invalid replication state sequence"
    );
    let timestamp = normalize_timestamp(
        fields
            .get("timestamp")
            .context("Missing replication timestamp")?,
    )?;
    Ok(ReplicationState {
        sequence,
        timestamp,
    })
}

pub fn sequence_path(sequence: u64) -> Result<String> {
    ensure!(
        sequence <= 999_999_999,
        "Replication sequence must fit the nine-digit download path"
    );
    let number = format!("{sequence:09}");
    Ok(format!(
        "{}/{}/{}",
        &number[..3],
        &number[3..6],
        &number[6..]
    ))
}

pub fn stamp(pbf: &Path, checksum: &Path, expected_url: &str) -> Result<Snapshot> {
    let checksum = fs::read_to_string(checksum)?;
    let expected = checksum
        .split_whitespace()
        .next()
        .context("Invalid source MD5 file")?
        .to_ascii_lowercase();
    ensure!(
        expected.len() == 32 && expected.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "Invalid source MD5 file"
    );
    let mut file = fs::File::open(pbf)?;
    let mut md5 = Md5::new();
    let mut sha256 = Sha256::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let length = file.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        md5.update(&buffer[..length]);
        sha256.update(&buffer[..length]);
    }
    ensure!(
        format!("{:x}", md5.finalize()) == expected,
        "PBF checksum mismatch; download this snapshot again"
    );
    let header = read_pbf_header(pbf)?;
    let timestamp = header
        .osmosis_replication_timestamp
        .context("PBF has no source replication timestamp")?;
    let timestamp = DateTime::from_timestamp(timestamp, 0)
        .context("Invalid PBF source replication timestamp")?
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let timestamp = normalize_timestamp(&timestamp)?;
    let sequence = u64::try_from(
        header
            .osmosis_replication_sequence_number
            .context("PBF has no valid regional replication sequence")?,
    )?;
    ensure!(
        sequence <= MAX_SEQUENCE,
        "Source replication sequence exceeds JSON safe integer range"
    );
    let url = replication_url(
        header
            .osmosis_replication_base_url
            .as_deref()
            .context("PBF has no regional replication URL")?,
    )?;
    ensure!(
        url == replication_url(expected_url)?,
        "PBF replication URL does not match the configured extract"
    );
    Ok(Snapshot {
        timestamp,
        sequence,
        sha256: format!("{:x}", sha256.finalize()),
        replication_url: url,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn work() -> tempfile::TempDir {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join(".build/tests");
        fs::create_dir_all(&scratch).unwrap();
        tempfile::Builder::new()
            .prefix("source-")
            .tempdir_in(scratch)
            .unwrap()
    }

    #[test]
    fn configured_catalog_is_valid() {
        regions(&Path::new(env!("CARGO_MANIFEST_DIR")).join("config/regions.json")).unwrap();
    }

    #[test]
    fn region_config_rejects_duplicate_ids_extracts_and_unsafe_paths() {
        let work = work();
        let path = work.path().join("regions.json");
        for entries in [
            serde_json::json!([]),
            serde_json::json!([{"id":"france","extract":"europe/france"},{"id":"france","extract":"europe/germany"}]),
            serde_json::json!([{"id":"france","extract":"europe/france"},{"id":"other","extract":"europe/france"}]),
            serde_json::json!([{"id":"../escape","extract":"europe/france"}]),
            serde_json::json!([{"id":"china","extract":"asia/../china"}]),
        ] {
            fs::write(
                &path,
                serde_json::to_vec(&serde_json::json!({"regions":entries})).unwrap(),
            )
            .unwrap();
            assert!(regions(&path).is_err());
        }
    }

    #[test]
    fn prepare_requires_unique_source_and_matching_replication_url() {
        let work = work();
        let index = work.path().join("index.json");
        let output = work.path().join("job");
        let region = Region {
            id: "france".into(),
            extract: "europe/france".into(),
        };
        let feature = serde_json::json!({"properties":{"urls":{"pbf":region.source_url(),"updates":region.updates_url()}},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}});
        fs::write(
            &index,
            serde_json::to_vec(&serde_json::json!({"features":[feature]})).unwrap(),
        )
        .unwrap();
        prepare(&region, &index, &output).unwrap();
        assert_eq!(
            fs::read_to_string(output.join("source.url"))
                .unwrap()
                .trim(),
            region.source_url()
        );
        let mut wrong = feature.clone();
        wrong["properties"]["urls"]["updates"] =
            serde_json::json!("https://download.geofabrik.de/europe/germany-updates");
        for features in [
            serde_json::json!([feature, feature]),
            serde_json::json!([wrong]),
            serde_json::json!([]),
        ] {
            fs::write(
                &index,
                serde_json::to_vec(&serde_json::json!({"features":features})).unwrap(),
            )
            .unwrap();
            assert!(prepare(&region, &index, &output).is_err());
        }
    }

    #[test]
    fn empty_catalog_coverage_is_a_retryable_source_failure_before_any_job_file() {
        let work = work();
        let index = work.path().join("index.json");
        let output = work.path().join("job");
        let region = Region {
            id: "jp-chubu".into(),
            extract: "asia/japan/chubu".into(),
        };
        let feature = serde_json::json!({"properties":{"urls":{"pbf":region.source_url(),"updates":region.updates_url()}},"geometry":{"type":"MultiPolygon","coordinates":[[[]]]}});
        fs::write(
            &index,
            serde_json::to_vec(&serde_json::json!({"features":[feature]})).unwrap(),
        )
        .unwrap();
        let error = prepare(&region, &index, &output).unwrap_err();
        assert!(crate::network::retryable(&error), "{error:#}");
        assert!(
            error
                .downcast_ref::<crate::network::SourceFailure>()
                .is_some()
        );
        assert!(!output.join("coverage.json").exists());
    }

    #[test]
    fn region_config_accepts_safe_extract_paths_without_a_geographic_allowlist() {
        let work = work();
        let path = work.path().join("regions.json");
        for extract in [
            "europe/germany/bayern",
            "russia/central-fed-district",
            "north-america/us/california",
            "north-america/canada/ontario",
            "australia-oceania/australia/new-south-wales",
            "asia/japan/kanto",
            "asia/taiwan",
            "africa/canary-islands",
            "asia/china/jiangsu",
            "asia/china",
            "south-america/brazil",
            "africa/kenya",
            "north-america/us",
            "asia/japan",
            "europe",
        ] {
            fs::write(
                &path,
                serde_json::to_vec(
                    &serde_json::json!({"regions":[{"id":"configured-region","extract":extract}]}),
                )
                .unwrap(),
            )
            .unwrap();
            let entries = regions(&path).unwrap_or_else(|error| panic!("{extract}: {error}"));
            assert_eq!(entries[0].extract, extract);
        }
        for extract in [
            "",
            "/europe/france",
            "europe/france/",
            "europe//france",
            "europe/../asia",
            "europe/France",
            "europe/france?query=1",
            "https://example.com/europe/france",
        ] {
            assert!(!valid_extract(extract), "{extract}");
        }
    }

    #[test]
    fn state_uses_regional_sequence_and_utc_timestamp() {
        let state = replication_state("# planet sequenceNumber=987654321\nsequenceNumber=42\ntimestamp=2025-01-02T03\\:04\\:05+02\\:00\n").unwrap();
        assert_eq!(state.sequence, 42);
        assert_eq!(state.timestamp, "2025-01-02T01:04:05Z");
        for invalid in [
            "",
            "sequenceNumber=1\nsequenceNumber=2\ntimestamp=2025-01-01T00:00:00Z",
            "sequenceNumber=-1\ntimestamp=2025-01-01T00:00:00Z",
            "sequenceNumber=9007199254740992\ntimestamp=2025-01-01T00:00:00Z",
            "sequenceNumber=1\ntimestamp=2025-01-01T00:00:00",
            "sequenceNumber=1\ntimestamp=2999-01-01T00:00:00Z",
        ] {
            let error = replication_state(invalid).unwrap_err();
            assert!(crate::network::retryable(&error), "{invalid:?}");
        }
    }

    #[test]
    fn replication_urls_and_download_paths_are_bounded() {
        assert_eq!(
            replication_url("http://download.geofabrik.de/europe/france-updates/").unwrap(),
            "https://download.geofabrik.de/europe/france-updates"
        );
        for invalid in [
            "https://evil.test/europe/france-updates",
            "https://download.geofabrik.de/europe/france-updates?q=1",
            "https://user@download.geofabrik.de/europe/france-updates",
            "file:///europe/france-updates",
            "https://download.geofabrik.de/updates",
        ] {
            assert!(replication_url(invalid).is_err());
        }
        assert_eq!(sequence_path(42).unwrap(), "000/000/042");
        assert_eq!(sequence_path(999_999_999).unwrap(), "999/999/999");
        assert!(sequence_path(1_000_000_000).is_err());
    }

    #[test]
    fn geofabrik_directory_urls_keep_the_stored_source_key() {
        let work = work();
        let index = work.path().join("index.json");
        let output = work.path().join("job");
        let region = Region {
            id: "lt".into(),
            extract: "europe/lithuania".into(),
        };
        let feature = serde_json::json!({"properties":{"urls":{
            "pbf":"https://download.geofabrik.de/europe/lithuania/lithuania-latest.osm.pbf",
            "updates":"https://download.geofabrik.de/europe/lithuania/updates"
        }},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}});
        fs::write(
            &index,
            serde_json::to_vec(&serde_json::json!({"features":[feature]})).unwrap(),
        )
        .unwrap();
        prepare(&region, &index, &output).unwrap();
        assert_eq!(
            fs::read_to_string(output.join("updates.url"))
                .unwrap()
                .trim(),
            "https://download.geofabrik.de/europe/lithuania-updates"
        );
        let identity = SourceIdentity::from_replication_url(
            "https://download.geofabrik.de/europe/germany/bayern/updates",
        )
        .unwrap();
        assert_eq!(
            identity.replication_url,
            "https://download.geofabrik.de/europe/germany/bayern-updates"
        );
        assert_eq!(
            identity.source_url().unwrap(),
            "https://download.geofabrik.de/europe/germany/bayern/bayern-latest.osm.pbf"
        );
        assert_eq!(
            replication_fetch_url(&identity.replication_url),
            "https://download.geofabrik.de/europe/germany/bayern/updates"
        );
        let osm_france = "https://download.openstreetmap.fr/replication/europe/france/minute";
        assert_eq!(replication_fetch_url(osm_france), osm_france);
    }

    #[test]
    fn resolve_missing_countries_skips_covered_and_excluded_and_maps_new_codes() {
        let configured =
            regions(&Path::new(env!("CARGO_MANIFEST_DIR")).join("config/regions.json")).unwrap();
        let catalog = serde_json::to_vec(&serde_json::json!({
            "features": [
                {
                    "properties": {
                        "id": "us",
                        "iso3166-1:alpha2": ["US"],
                        "urls": { "pbf": "https://download.geofabrik.de/north-america/us/us-latest.osm.pbf" }
                    }
                },
                {
                    "properties": {
                        "id": "china",
                        "iso3166-1:alpha2": ["CN"],
                        "urls": { "pbf": "https://download.geofabrik.de/asia/china/china-latest.osm.pbf" }
                    }
                },
                {
                    "properties": {
                        "id": "russia",
                        "iso3166-1:alpha2": ["RU"],
                        "urls": { "pbf": "https://download.geofabrik.de/russia/russia-latest.osm.pbf" }
                    }
                },
                {
                    "properties": {
                        "id": "chile",
                        "iso3166-1:alpha2": ["CL"],
                        "urls": { "pbf": "https://download.geofabrik.de/south-america/chile/chile-latest.osm.pbf" }
                    }
                },
                {
                    "properties": {
                        "id": "philippines",
                        "iso3166-1:alpha2": ["PH"],
                        "urls": { "pbf": "https://download.geofabrik.de/asia/philippines/philippines-latest.osm.pbf" }
                    }
                }
            ]
        }))
        .unwrap();
        let countries = vec![
            "CN".into(),
            "RU".into(),
            "US".into(),
            "SA".into(),
            "SG".into(),
            "HK".into(),
            "PH".into(),
            "CL".into(),
            "IM".into(),
            "TT".into(),
        ];
        let added = resolve_missing_countries(&configured, &catalog, &countries).unwrap();
        assert_eq!(
            added,
            vec![
                Region {
                    id: "cl".into(),
                    extract: "south-america/chile".into(),
                },
                Region {
                    id: "ph".into(),
                    extract: "asia/philippines".into(),
                },
            ]
        );
    }
}
