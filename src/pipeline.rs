use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};

use crate::{
    build,
    config::{Environment, Runtime},
    dispatch, format, incremental, progress,
    publish::{ProgressReporter, PublishConfig, Publisher},
    source::{self, FallbackSource, Region, ReplicationState, SourceIdentity, SourceProvider},
    storage::{atomic_write, sync_directory},
};

const INDEX_URL: &str = "https://download.geofabrik.de/index-v1.json";
const DEFAULT_USER_COUNTRIES_URL: &str = "https://apple.autheai.com/api/user_countries";
const MAX_USER_COUNTRIES_RESPONSE: usize = 64 * 1024;
const FINISHED_BATCH_POLL: Duration = Duration::from_secs(300);

#[derive(serde::Deserialize)]
struct UserCountriesPayload {
    countries: Vec<UserCountryEntry>,
}

#[derive(serde::Deserialize)]
struct UserCountryEntry {
    country: String,
    users: u64,
}

fn disk_check(directory: &Path, minimum_gib: u64) -> Result<()> {
    let available = fs2::available_space(directory)
        .with_context(|| format!("Cannot inspect free space at {}", directory.display()))?;
    ensure!(
        available / (1024 * 1024 * 1024) >= minimum_gib,
        "Need {minimum_gib} GiB free at {}; available {} GiB",
        directory.display(),
        available / (1024 * 1024 * 1024)
    );
    Ok(())
}

struct Downloader {
    client: Client,
    executor: Option<tokio::runtime::Runtime>,
    control: Option<Arc<DownloadControl>>,
}

#[derive(Default)]
struct DownloadControl {
    cancelled: AtomicBool,
    failed: AtomicBool,
    foreground: AtomicBool,
    changed: tokio::sync::Notify,
    pipeline: Option<(Arc<PipelineFlow>, usize)>,
}

impl DownloadControl {
    fn download_turn(&self) -> Result<()> {
        if let Some((flow, slot)) = &self.pipeline {
            while !self.foreground.load(Ordering::Acquire)
                && !flow.sources_ready.lock().expect("source readiness lock")[1 - slot]
            {
                ensure!(
                    !self.cancelled.load(Ordering::Acquire),
                    "Prefetch cancelled"
                );
                flow.wait(Duration::from_millis(20));
            }
        }
        ensure!(
            !self.cancelled.load(Ordering::Acquire),
            "Prefetch cancelled"
        );
        Ok(())
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    fn consume(&self) {
        self.foreground.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    async fn cancelled(&self) {
        loop {
            let changed = self.changed.notified();
            if self.cancelled.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    }
}

impl Downloader {
    fn new(runtime: &Runtime) -> Result<Self> {
        let client = Client::builder()
            .connect_timeout(runtime.connect_timeout)
            .retry(reqwest::retry::never())
            .redirect(Policy::custom(|attempt| {
                if attempt.url().scheme() != "https" {
                    attempt.error("Downloads require HTTPS redirects")
                } else if !matches!(
                    attempt.url().host_str(),
                    Some("download.geofabrik.de" | "download.openstreetmap.fr")
                ) || !attempt.url().username().is_empty()
                    || attempt.url().password().is_some()
                    || attempt.url().port().is_some()
                    || attempt
                        .previous()
                        .first()
                        .is_some_and(|url| url.host_str() != attempt.url().host_str())
                {
                    attempt.error("Downloads require an approved source host")
                } else if attempt.previous().len() >= 10 {
                    attempt.error(crate::network::Transient(
                        "Too many download redirects".into(),
                    ))
                } else {
                    attempt.follow()
                }
            }))
            .build()?;
        Ok(Self {
            client,
            executor: Some(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?,
            ),
            control: None,
        })
    }

    fn download(
        &self,
        runtime: &Runtime,
        url: &str,
        path: &Path,
        limit: Option<u64>,
    ) -> Result<()> {
        ensure!(
            reqwest::Url::parse(url)?.scheme() == "https",
            "Downloads require HTTPS"
        );
        let timeout = match limit {
            None => runtime.download_timeout,
            Some(limit) if limit <= 16_384 => runtime.metadata_timeout,
            Some(_) => runtime.diff_timeout,
        };
        let partial = path.with_file_name(format!(
            "{}.part",
            path.file_name()
                .context("Invalid download path")?
                .to_string_lossy()
        ));
        self.executor().block_on(async {
            let mut attempt = 0_u32;
            loop {
                let result = self
                    .download_attempt(runtime, url, &partial, timeout, limit)
                    .await;
                match result {
                    Ok(()) => {
                        fs::rename(&partial, path)?;
                        return Ok(());
                    }
                    Err(error)
                        if (self.control.is_none() || attempt < runtime.download_retries)
                            && crate::network::retryable(&error) =>
                    {
                        self.check_cancelled()?;
                        progress::message(&format!(
                            "Download attempt {} failed: {error}",
                            attempt.saturating_add(1)
                        ));
                        let delay = crate::network::retry_delay(
                            &error,
                            runtime.download_retry_delay,
                            attempt,
                        );
                        self.interruptible(tokio::time::sleep(delay)).await?;
                        attempt = attempt.saturating_add(1);
                    }
                    Err(error) => return Err(error),
                }
            }
        })
    }

    fn check_cancelled(&self) -> Result<()> {
        if let Some((flow, _)) = self
            .control
            .as_ref()
            .and_then(|control| control.pipeline.as_ref())
        {
            flow.check()?;
        }
        ensure!(
            self.control
                .as_ref()
                .is_none_or(|control| !control.cancelled.load(Ordering::Acquire)),
            "Prefetch cancelled"
        );
        Ok(())
    }

    fn executor(&self) -> &tokio::runtime::Runtime {
        self.executor
            .as_ref()
            .expect("Download executor is available")
    }

    async fn interruptible<T>(&self, future: impl std::future::Future<Output = T>) -> Result<T> {
        if let Some(control) = &self.control {
            tokio::select! {
                biased;
                _ = control.cancelled() => {
                    self.check_cancelled()?;
                    bail!("Prefetch cancelled")
                },
                result = future => Ok(result),
            }
        } else {
            Ok(future.await)
        }
    }

    async fn budget(&self, runtime: &Runtime, path: &Path, remaining: u64) -> Result<Duration> {
        let Some(control) = &self.control else {
            return Ok(Duration::ZERO);
        };
        let started = std::time::Instant::now();
        let mut paused = false;
        loop {
            self.check_cancelled()?;
            let foreground = control.foreground.load(Ordering::Acquire);
            let reserve = if foreground {
                runtime.min_free_gib
            } else {
                runtime.start_free_gib.max(runtime.min_free_gib)
            }
            .checked_mul(1024 * 1024 * 1024)
            .context("Disk reserve overflow")?;
            let needed = reserve
                .checked_add(remaining)
                .context("Download disk budget overflow")?;
            let available = fs2::available_space(path)?;
            if available >= needed {
                if paused {
                    progress::message(&format!(
                        "Prefetch resumed at {}: {} GiB free",
                        path.display(),
                        available / (1024 * 1024 * 1024)
                    ));
                }
                return Ok(started.elapsed());
            }
            if foreground {
                ensure!(
                    control
                        .pipeline
                        .as_ref()
                        .is_some_and(|(flow, slot)| flow.can_reclaim(*slot)),
                    "Insufficient space for download and {} GiB reserve at {}",
                    runtime.min_free_gib,
                    path.display()
                );
            } else if control
                .pipeline
                .as_ref()
                .is_some_and(|(flow, _)| flow.download_waiting.load(Ordering::Acquire) != 0)
            {
                progress::message(&format!(
                    "Prefetch yielded at {}: a foreground download is waiting",
                    path.display()
                ));
                return Err(Yielded.into());
            }
            if !paused {
                progress::message(&format!(
                    "Prefetch paused at {}: {} GiB free, {} GiB reserved for current work and remaining download",
                    path.display(),
                    available / (1024 * 1024 * 1024),
                    needed.div_ceil(1024 * 1024 * 1024)
                ));
                paused = true;
            }
            self.interruptible(tokio::time::sleep(Duration::from_secs(1)))
                .await?;
        }
    }

    async fn download_attempt(
        &self,
        runtime: &Runtime,
        url: &str,
        path: &Path,
        timeout: Duration,
        limit: Option<u64>,
    ) -> Result<()> {
        let mut deadline = tokio::time::Instant::now() + timeout;
        let mut response = self
            .interruptible(tokio::time::timeout_at(
                deadline,
                self.client.get(url).send(),
            ))
            .await?
            .map_err(|_| crate::network::Transient("Download request timed out".into()))?
            .map_err(crate::network::request)?;
        if !response.status().is_success() {
            let error = anyhow::Error::new(crate::network::Transient(format!(
                "Source download failed: HTTP {} at {url}",
                response.status()
            )));
            return Err(
                match response
                    .headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(retry_after)
                {
                    Some(delay) => error.context(crate::network::RetryAfter(delay)),
                    None => error,
                },
            );
        }
        if let (Some(length), Some(limit)) = (response.content_length(), limit) {
            ensure!(length <= limit, "Download exceeds limit: {url}");
        }
        let directory = path.parent().context("Invalid download directory")?;
        let mut file = fs::File::create(path)?;
        deadline += self
            .budget(
                runtime,
                directory,
                response.content_length().unwrap_or(16 * 1024 * 1024),
            )
            .await?;
        let mut length = 0_u64;
        let mut checked = 0_u64;
        let expected = response.content_length();
        loop {
            let Some(buffer) = self
                .interruptible(tokio::time::timeout_at(deadline, response.chunk()))
                .await?
                .map_err(|_| crate::network::Transient("Download response timed out".into()))?
                .map_err(crate::network::request)?
            else {
                break;
            };
            let count = buffer.len();
            let written = length;
            length = length
                .checked_add(count as u64)
                .context("Download size overflow")?;
            ensure!(
                limit.is_none_or(|limit| length <= limit),
                "Download exceeds limit: {url}"
            );
            if length.saturating_sub(checked) >= 16 * 1024 * 1024 {
                deadline += self
                    .budget(
                        runtime,
                        directory,
                        expected.map_or(16 * 1024 * 1024, |expected| {
                            expected.saturating_sub(written)
                        }),
                    )
                    .await?;
                checked = length;
            }
            self.check_cancelled()?;
            file.write_all(&buffer)?;
        }
        crate::storage::sync_file(&file)?;
        Ok(())
    }

    fn remote_state(
        &self,
        runtime: &Runtime,
        url: &str,
        work: &Path,
        sequence: Option<u64>,
    ) -> Result<ReplicationState> {
        let suffix = match sequence {
            Some(sequence) => format!("{}.state", source::sequence_path(sequence)?),
            None => "state".into(),
        };
        let path = work.join("state.txt");
        self.download(runtime, &format!("{url}/{suffix}.txt"), &path, Some(16_384))?;
        let state = source::replication_state(&String::from_utf8_lossy(&fs::read(path)?))
            .with_context(|| format!("{url}/{suffix}.txt"))?;
        ensure!(
            sequence.is_none_or(|sequence| sequence == state.sequence),
            crate::network::Transient(format!(
                "Replication state is not ready: requested sequence {sequence:?}, received {}",
                state.sequence
            ))
        );
        Ok(state)
    }

    fn source_snapshot(
        &self,
        runtime: &Runtime,
        entry: &Region,
        catalog: &Path,
        job: &Path,
    ) -> Result<()> {
        if !catalog.try_exists()? {
            self.download(runtime, INDEX_URL, catalog, Some(64 * 1024 * 1024))?;
        }
        source::prepare(entry, catalog, job)?;
        let url = entry.source_url();
        progress::message(&format!("[{}] Preparing source snapshot: {url}", entry.id));
        self.snapshot(
            runtime,
            &SourceIdentity::from_replication_url(&entry.updates_url())?,
            job,
        )
    }

    fn fallback_snapshot(
        &self,
        runtime: &Runtime,
        source: &FallbackSource,
        job: &Path,
    ) -> Result<()> {
        source::prepare_fallback(source, job)?;
        self.snapshot(runtime, &source.identity(), job)
    }

    fn snapshot(&self, runtime: &Runtime, identity: &SourceIdentity, job: &Path) -> Result<()> {
        self.snapshot_with_download(runtime, identity, job, |url, path, limit| {
            self.download(runtime, url, path, limit)
        })
    }

    fn snapshot_with_download(
        &self,
        runtime: &Runtime,
        identity: &SourceIdentity,
        job: &Path,
        mut download: impl FnMut(&str, &Path, Option<u64>) -> Result<()>,
    ) -> Result<()> {
        let checksum = identity.checksum_url()?;
        let pbf = job.join("source.osm.pbf");
        let stored_checksum = job.join("source.md5");
        let mut attempt = 0_u32;
        loop {
            self.check_cancelled()?;
            download(&checksum, &job.join("before.md5"), Some(4096))?;
            let reused = pbf.is_file()
                && source::stamp(&pbf, &job.join("before.md5"), &identity.replication_url).is_ok();
            if !reused {
                download(&identity.source_url()?, &pbf, None)?;
            }
            download(&checksum, &stored_checksum, Some(4096))?;
            if fs::read(job.join("before.md5"))? != fs::read(job.join("source.md5"))? {
                if self.control.is_some() && attempt >= runtime.download_retries {
                    return Err(crate::network::Transient(
                        "Source snapshot changed during download".into(),
                    )
                    .into());
                }
            } else {
                let stamp = if reused {
                    Ok(())
                } else {
                    source::stamp(&pbf, &stored_checksum, &identity.replication_url).map(|_| ())
                };
                match stamp {
                    Ok(()) => return Ok(()),
                    Err(error) if attempt >= runtime.download_retries => {
                        return Err(crate::network::Transient(format!(
                            "Source snapshot is invalid: {error:#}"
                        ))
                        .into());
                    }
                    Err(_) => {}
                }
            }
            self.executor().block_on(async {
                self.interruptible(tokio::time::sleep(crate::network::backoff(
                    runtime.download_retry_delay,
                    attempt,
                )))
                .await
            })?;
            attempt = attempt.saturating_add(1);
        }
    }
}

fn retry_after(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    (date.with_timezone(&chrono::Utc) - chrono::Utc::now())
        .to_std()
        .ok()
}

impl Drop for Downloader {
    fn drop(&mut self) {
        if let Some(executor) = self.executor.take() {
            executor.shutdown_background();
        }
    }
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .with_context(|| format!("Missing index field: {key}"))
}

fn sequence(value: &Value) -> Result<u64> {
    value["sequence"].as_u64().context("Missing index sequence")
}

fn replication_progress(earlier: &ReplicationState, later: &ReplicationState) -> Result<()> {
    ensure!(
        (later.sequence > earlier.sequence && later.timestamp >= earlier.timestamp)
            || later == earlier,
        crate::network::Transient(format!(
            "Regional replication is not ready: sequence {} at {} conflicts with sequence {} at {}; retaining the local index",
            later.sequence, later.timestamp, earlier.sequence, earlier.timestamp
        ))
    );
    Ok(())
}

fn status(entry: &Region, data: &Path, runtime: &Runtime) -> Result<Value> {
    let state = data.join(&entry.id);
    ensure!(
        state.is_dir(),
        "{} has no incremental index; run osm init {} first",
        entry.id,
        entry.id
    );
    let current = incremental::status(&state, &runtime.compute_options())?;
    let identity = incremental::source_identity(&state)?;
    ensure!(
        string(&current, "region")? == entry.id
            && (identity.provider != SourceProvider::Geofabrik
                || identity.replication_url == entry.updates_url()),
        "Incremental index does not match the configured regional source"
    );
    Ok(current)
}

struct Operations<'a> {
    runtime: &'a Runtime,
    environment: &'a Environment,
    scratch: &'a Path,
    downloader: Downloader,
    catalog: PathBuf,
    publisher: Option<Publisher>,
    lease: Option<&'a dispatch::Guard>,
    prefetch: Option<Prefetch>,
    source: Option<&'a FallbackSource>,
}

struct Prefetch {
    region: String,
    control: Arc<DownloadControl>,
    task: Option<JoinHandle<Result<tempfile::TempDir>>>,
    error: Option<anyhow::Error>,
}

impl Prefetch {
    fn start(runtime: &Runtime, entry: &Region, catalog: &Path, data: &Path) -> Self {
        Self::controlled(
            runtime,
            entry,
            catalog,
            data,
            Arc::new(DownloadControl::default()),
            false,
        )
    }

    fn controlled(
        runtime: &Runtime,
        entry: &Region,
        catalog: &Path,
        data: &Path,
        control: Arc<DownloadControl>,
        retry_elsewhere: bool,
    ) -> Self {
        let thread_control = Arc::clone(&control);
        let runtime = runtime.clone();
        let entry = entry.clone();
        let region = entry.id.clone();
        let catalog = catalog.to_path_buf();
        let downloads = data.join(".downloads");
        let result = std::thread::Builder::new()
            .name(format!("prefetch-{region}"))
            .spawn(move || {
                let _label = progress::region(&entry.id);
                let result = (|| -> Result<tempfile::TempDir> {
                    let pipeline = thread_control.pipeline.clone();
                    thread_control.download_turn()?;
                    let _download = pipeline
                        .as_ref()
                        .map(|(flow, _)| flow.download.lock().expect("download lock"));
                    fs::create_dir_all(&downloads)?;
                    let job = tempfile::Builder::new()
                        .prefix(&format!("{}-", entry.id))
                        .rand_bytes(10)
                        .tempdir_in(downloads)?;
                    let mut downloader = Downloader::new(&runtime)?;
                    downloader.control = Some(Arc::clone(&thread_control));
                    downloader.source_snapshot(&runtime, &entry, &catalog, job.path())?;
                    if !retry_elsewhere && let Some((flow, slot)) = pipeline.as_ref() {
                        flow.sources_ready.lock().expect("source readiness lock")[*slot] = true;
                        flow.changed.notify_all();
                    }
                    Ok(job)
                })();
                if let Err(error) = &result
                    && !retry_elsewhere
                    && !thread_control.cancelled.load(Ordering::Acquire)
                    && error.downcast_ref::<Yielded>().is_none()
                    && let Some((flow, _)) = &thread_control.pipeline
                {
                    thread_control.failed.store(true, Ordering::Release);
                    if !crate::network::retryable(error) {
                        flow.record_failure(crate::network::summary(
                            error,
                            format!("Region {} prefetch failed: {error:#}", entry.id),
                        ));
                        flow.stop();
                    }
                }
                result
            });
        let (task, error) = match result {
            Ok(task) => (Some(task), None),
            Err(error) => (None, Some(error.into())),
        };
        Self {
            region,
            control,
            task,
            error,
        }
    }

    fn consume(mut self) -> Result<PathBuf> {
        self.control.consume();
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        let job = self
            .task
            .take()
            .context("Missing prefetch task")?
            .join()
            .map_err(|_| anyhow::anyhow!("Prefetch thread panicked"))??;
        Ok(job.keep())
    }
}

impl Drop for Prefetch {
    fn drop(&mut self) {
        self.control.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

impl Operations<'_> {
    fn check_disks(&self, data: &Path, minimum_gib: u64) -> Result<()> {
        disk_check(data, minimum_gib)?;
        disk_check(self.scratch, minimum_gib)
    }

    fn publisher(&mut self) -> Result<&Publisher> {
        if self.publisher.is_none() {
            self.publisher = Some(Publisher::new(
                self.runtime,
                &PublishConfig::from_environment(self.environment)?,
            )?);
        }
        Ok(self.publisher.as_ref().expect("Publisher is initialized"))
    }

    fn initialize(
        &mut self,
        entry: &Region,
        data: &Path,
        job: Option<&Path>,
        next: Option<&Region>,
    ) -> Result<Value> {
        let pending = if self
            .prefetch
            .as_ref()
            .is_some_and(|prefetch| prefetch.region == entry.id)
        {
            self.prefetch.take()
        } else {
            None
        };
        let state = data.join(&entry.id);
        ensure!(
            !state.try_exists()?,
            "Incremental index already exists: {}",
            state.display()
        );
        self.check_disks(data, self.runtime.start_free_gib)?;
        let prefetched = match pending {
            Some(pending) if job.is_none() => match pending.consume() {
                Ok(job) => Some(job),
                Err(error) if error.downcast_ref::<Yielded>().is_some() => None,
                Err(error) => return Err(error),
            },
            _ => None,
        };
        let job = match (job, prefetched) {
            (Some(job), _) => job.canonicalize()?,
            (None, Some(prefetched)) => prefetched,
            (None, None) => {
                let pipeline = self
                    .downloader
                    .control
                    .as_ref()
                    .and_then(|control| control.pipeline.clone());
                let _download = pipeline
                    .as_ref()
                    .map(|(flow, _)| flow.foreground_download());
                let downloads = data.join(".downloads");
                fs::create_dir_all(&downloads)?;
                let retained = retained_download(data, entry, &self.identity(entry)?)?;
                let temporary = if retained.is_none() {
                    Some(
                        tempfile::Builder::new()
                            .prefix(&format!("{}-", entry.id))
                            .rand_bytes(10)
                            .tempdir_in(&downloads)?,
                    )
                } else {
                    None
                };
                let job = retained.unwrap_or_else(|| {
                    temporary
                        .as_ref()
                        .expect("New download directory")
                        .path()
                        .to_path_buf()
                });
                if let Some(source) = self.source {
                    self.downloader
                        .fallback_snapshot(self.runtime, source, &job)?;
                } else {
                    self.downloader
                        .source_snapshot(self.runtime, entry, &self.catalog, &job)?;
                }
                match temporary {
                    Some(temporary) => temporary.keep(),
                    None => job,
                }
            }
        };
        ensure!(
            fs::read_to_string(job.join("source.url"))?.trim()
                == self.identity(entry)?.source_url()?,
            "Downloaded job does not match the configured regional source"
        );
        let pbf = job.join("source.osm.pbf");
        progress::message(&format!(
            "[{}] Checking complete source and replication header",
            entry.id
        ));
        let metadata = source::stamp(
            &pbf,
            &job.join("source.md5"),
            &self.identity(entry)?.replication_url,
        )?;
        let work = tempfile::Builder::new().prefix("init-").tempdir_in(data)?;
        let anchor = self.downloader.remote_state(
            self.runtime,
            &source::replication_fetch_url(&metadata.replication_url),
            work.path(),
            Some(metadata.sequence),
        )?;
        replication_progress(
            &ReplicationState {
                sequence: metadata.sequence,
                timestamp: metadata.timestamp.clone(),
            },
            &anchor,
        )?;
        let candidate = work.path().join("index");
        self.check_disks(data, self.runtime.min_free_gib)?;
        self.downloader.check_cancelled()?;
        self.start_prefetch(next, data);
        progress::message(&format!(
            "[{}] Building persistent object index from the complete source",
            entry.id
        ));
        incremental::initialize(
            &incremental::InitOptions {
                input: pbf,
                state: candidate.clone(),
                coverage: job.join("coverage.json"),
                region: entry.id.clone(),
                source_timestamp: metadata.timestamp,
                source_sequence: metadata.sequence,
                source_sha256: metadata.sha256,
                replication_url: metadata.replication_url,
            },
            &self.runtime.compute_options(),
        )?;
        self.check_disks(data, self.runtime.min_free_gib)?;
        fs::rename(&candidate, &state)?;
        sync_directory(data)?;
        let current = status(entry, data, self.runtime)?;
        progress::message(&format!(
            "[{}] Index ready at sequence {}: {}",
            entry.id,
            sequence(&current)?,
            string(&current, "output")?
        ));
        Ok(current)
    }

    fn update(&self, entry: &Region, data: &Path) -> Result<Value> {
        self.check_disks(data, self.runtime.min_free_gib)?;
        let mut current = status(entry, data, self.runtime)?;
        ensure!(
            incremental::source_identity(&data.join(&entry.id))? == self.identity(entry)?,
            "Incremental index does not match the configured regional source"
        );
        let work = tempfile::Builder::new()
            .prefix("replication-")
            .tempdir_in(data)?;
        let url = source::replication_fetch_url(string(&current, "replicationUrl")?);
        let anchor = self.downloader.remote_state(
            self.runtime,
            &url,
            work.path(),
            Some(sequence(&current)?),
        )?;
        replication_progress(
            &ReplicationState {
                sequence: sequence(&current)?,
                timestamp: string(&current, "timestamp")?.to_owned(),
            },
            &anchor,
        )?;
        let latest = self
            .downloader
            .remote_state(self.runtime, &url, work.path(), None)?;
        replication_progress(&anchor, &latest)?;
        let pending = latest.sequence - anchor.sequence;
        if let Some(source) = self.source {
            source::prepare_fallback(source, work.path())?;
        } else {
            if !self.catalog.try_exists()? {
                self.downloader.download(
                    self.runtime,
                    INDEX_URL,
                    &self.catalog,
                    Some(64 * 1024 * 1024),
                )?;
            }
            source::prepare(entry, &self.catalog, work.path())?;
        }
        let coverage_path = work.path().join("coverage.json");
        let coverage_hash = format::hash_bytes(&format::canonical_json(&format::read_coverage(
            &coverage_path,
        )?)?);
        if self.source.is_some() {
            ensure!(
                string(&current, "coverageSHA256")? == coverage_hash,
                "Approved fallback coverage changed; the index requires a newly qualified full snapshot"
            );
        } else {
            ensure!(
                pending != 0 || string(&current, "coverageSHA256")? == coverage_hash,
                crate::network::Transient("Catalog coverage changed without a new regional replication sequence; waiting for the next extract".into())
            );
        }
        progress::message(&format!(
            "[{}] {pending} replication changes: {} → {}",
            entry.id, anchor.sequence, latest.sequence
        ));
        for number in anchor.sequence + 1..=latest.sequence {
            self.downloader.check_cancelled()?;
            if let Some(guard) = self.lease {
                guard.lease()?;
            }
            self.check_disks(data, self.runtime.min_free_gib)?;
            let next =
                self.downloader
                    .remote_state(self.runtime, &url, work.path(), Some(number))?;
            replication_progress(
                &ReplicationState {
                    sequence: sequence(&current)?,
                    timestamp: string(&current, "timestamp")?.to_owned(),
                },
                &next,
            )?;
            replication_progress(&next, &latest)?;
            let change = work.path().join("change.osc.gz");
            self.downloader.download(
                self.runtime,
                &format!("{url}/{}.osc.gz", source::sequence_path(number)?),
                &change,
                Some(self.runtime.diff_max_bytes),
            )?;
            current = incremental::apply_diff(
                &incremental::ApplyOptions {
                    input: change,
                    state: data.join(&entry.id),
                    sequence: number,
                    timestamp: next.timestamp,
                    coverage: (number == latest.sequence).then(|| coverage_path.clone()),
                },
                &self.runtime.compute_options(),
            )?;
            progress::message(&format!(
                "[{}] Applied sequence {number}/{}",
                entry.id, latest.sequence
            ));
        }
        Ok(current)
    }

    fn identity(&self, entry: &Region) -> Result<SourceIdentity> {
        match self.source {
            Some(source) => Ok(source.identity()),
            None => SourceIdentity::from_replication_url(&entry.updates_url()),
        }
    }
}

trait RegionalOperations {
    fn initialize(
        &mut self,
        entry: &Region,
        data: &Path,
        job: Option<&Path>,
        next: Option<&Region>,
    ) -> Result<Value>;
    fn update(&mut self, entry: &Region, data: &Path) -> Result<Value>;
    fn status(&mut self, entry: &Region, data: &Path) -> Result<Value>;
    fn publish(&mut self, output: &Path) -> Result<()>;
    fn published_regions(&mut self) -> Result<BTreeMap<String, String>>;
    fn start_prefetch(&mut self, next: Option<&Region>, data: &Path);
    fn cancel_prefetch(&mut self) {}
}

impl RegionalOperations for Operations<'_> {
    fn initialize(
        &mut self,
        entry: &Region,
        data: &Path,
        job: Option<&Path>,
        next: Option<&Region>,
    ) -> Result<Value> {
        Operations::initialize(self, entry, data, job, next)
    }
    fn update(&mut self, entry: &Region, data: &Path) -> Result<Value> {
        Operations::update(self, entry, data)
    }
    fn status(&mut self, entry: &Region, data: &Path) -> Result<Value> {
        status(entry, data, self.runtime)
    }
    fn publish(&mut self, output: &Path) -> Result<()> {
        let lease = self
            .lease
            .context("Publication requires a claimed task")?
            .lease()?;
        let mut reporter = ProgressReporter::default();
        self.publisher()?
            .publish(output, &lease, |event| reporter.update(event))?;
        Ok(())
    }
    fn published_regions(&mut self) -> Result<BTreeMap<String, String>> {
        let Some(state) = self.publisher()?.read_state()? else {
            return Ok(BTreeMap::new());
        };
        Ok(state
            .regions
            .into_iter()
            .map(|region| (region.region, region.manifest))
            .collect())
    }
    fn cancel_prefetch(&mut self) {
        self.prefetch = None;
    }
    fn start_prefetch(&mut self, next: Option<&Region>, data: &Path) {
        if self.prefetch.is_none()
            && let Some(next) = next
        {
            self.prefetch = Some(Prefetch::start(self.runtime, next, &self.catalog, data));
        }
    }
}

fn is_symlink(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(metadata.file_type().is_symlink()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn reject_symlinks(paths: &[&Path]) -> Result<()> {
    for path in paths {
        ensure!(
            !is_symlink(path)?,
            "Cleanup paths must not be symbolic links: {}",
            path.display()
        );
    }
    Ok(())
}

fn managed_download(name: &str, entry: &Region) -> bool {
    name.strip_prefix(&format!("{}-", entry.id))
        .is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        })
}

fn retained_download(
    data: &Path,
    entry: &Region,
    identity: &SourceIdentity,
) -> Result<Option<PathBuf>> {
    let downloads = data.join(".downloads");
    reject_symlinks(&[data, &downloads])?;
    if !downloads.try_exists()? {
        return Ok(None);
    }
    let mut jobs = fs::read_dir(&downloads)?.collect::<std::io::Result<Vec<_>>>()?;
    jobs.sort_by_key(|job| job.file_name());
    let source = identity.source_url()?;
    for job in jobs {
        if !job
            .file_name()
            .to_str()
            .is_some_and(|name| managed_download(name, entry))
        {
            continue;
        }
        let path = job.path();
        reject_symlinks(&[&path])?;
        if !path.is_dir() {
            continue;
        }
        for file in fs::read_dir(&path)? {
            reject_symlinks(&[&file?.path()])?;
        }
        if [
            "source.url",
            "source.osm.pbf",
            "source.md5",
            "coverage.json",
        ]
        .iter()
        .all(|name| path.join(name).is_file())
            && fs::read_to_string(path.join("source.url"))?.trim() == source
        {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn sweep_interrupted(data: &Path, scratch: &Path) -> Result<()> {
    let downloads = data.join(".downloads");
    reject_symlinks(&[data, scratch, &downloads])?;
    let mut targets = Vec::new();
    for (directory, prefixes) in [
        (data, &["init-", "replication-"][..]),
        (scratch, &["catalog-"][..]),
    ] {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| prefixes.iter().any(|prefix| name.starts_with(prefix)))
            {
                targets.push(entry.path());
            }
        }
    }
    if downloads.try_exists()? {
        for entry in fs::read_dir(&downloads)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir()
                && ![
                    "source.url",
                    "source.osm.pbf",
                    "source.md5",
                    "coverage.json",
                ]
                .iter()
                .all(|name| path.join(name).is_file())
            {
                targets.push(path);
            }
        }
    }
    for target in &targets {
        fs::remove_dir_all(target)?;
    }
    if !targets.is_empty() {
        progress::message(&format!(
            "Removed {} directories left by interrupted work",
            targets.len()
        ));
    }
    Ok(())
}

fn validate_release(path: &Path, entry: &Region, manifest: &str) -> Result<()> {
    let release: Value = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(
        release["region"].as_str() == Some(&entry.id)
            && release["manifest"].as_str() == Some(manifest),
        "Local release does not match the confirmed published manifest"
    );
    Ok(())
}

pub fn resume_cleanup(entry: &Region, data: &Path, manifest: &str) -> Result<()> {
    let marker = data.join(format!(".cleanup-{}.json", entry.id));
    let downloads = data.join(".downloads");
    reject_symlinks(&[data, &marker, &downloads])?;
    ensure!(
        fs::metadata(&marker)?.len() <= 1024 * 1024,
        "Invalid cleanup record"
    );
    let record: Value = serde_json::from_slice(&fs::read(&marker)?)?;
    let sources = cleanup_sources(entry, &record)?;
    ensure!(
        format::is_hash(manifest)
            && record["region"].as_str() == Some(&entry.id)
            && record["manifest"].as_str() == Some(manifest),
        "Cleanup record does not match the published region manifest"
    );
    let names = record["downloads"]
        .as_array()
        .context("Invalid download path in cleanup record")?;
    let mut targets = vec![data.join(&entry.id)];
    for name in names {
        let name = name
            .as_str()
            .context("Invalid download path in cleanup record")?;
        ensure!(
            managed_download(name, entry),
            "Invalid download path in cleanup record"
        );
        targets.push(downloads.join(name));
    }
    for target in &targets {
        reject_symlinks(&[target])?;
        ensure!(
            !target.try_exists()? || target.is_dir(),
            "Cleanup target is not a managed directory: {}",
            target.display()
        );
    }
    let release = targets[0].join("output/release.json");
    reject_symlinks(&[release.parent().context("Invalid release path")?, &release])?;
    if release.try_exists()? {
        validate_release(&release, entry, manifest)?;
    }
    for target in &targets[1..] {
        let url = target.join("source.url");
        reject_symlinks(&[&url])?;
        if url.try_exists()? {
            ensure!(
                sources.contains(&fs::read_to_string(&url)?.trim().to_owned()),
                "Download source changed after publication"
            );
        }
    }
    for target in targets {
        if target.try_exists()? {
            fs::remove_dir_all(target)?;
        }
    }
    if downloads.try_exists()? {
        sync_directory(&downloads)?;
    }
    fs::remove_file(marker)?;
    sync_directory(data)?;
    progress::message(&format!(
        "[{}] Published data removed from local disk",
        entry.id
    ));
    Ok(())
}

pub fn cleanup_region(entry: &Region, data: &Path, manifest: &str) -> Result<()> {
    cleanup_region_sources(entry, data, manifest, &[entry.source_url()])
}

fn cleanup_sources(entry: &Region, record: &Value) -> Result<Vec<String>> {
    let Some(sources) = record.get("sources") else {
        return Ok(vec![entry.source_url()]);
    };
    let sources: Vec<String> = serde_json::from_value(sources.clone())?;
    ensure!(
        !sources.is_empty() && sources.len() <= 2,
        "Invalid cleanup sources"
    );
    for source in &sources {
        // Records written before the 2026-12 Geofabrik layout carry `{extract}-latest.osm.pbf`.
        if source == &entry.source_url()
            || *source
                == format!(
                    "https://download.geofabrik.de/{}-latest.osm.pbf",
                    entry.extract
                )
        {
            continue;
        }
        let extract = source
            .strip_prefix("https://download.openstreetmap.fr/extracts/")
            .and_then(|value| value.strip_suffix(".osm.pbf"))
            .context("Invalid cleanup source")?;
        let identity = SourceIdentity::from_replication_url(&format!(
            "https://download.openstreetmap.fr/replication/{extract}/minute"
        ))?;
        ensure!(identity.source_url()? == *source, "Invalid cleanup source");
    }
    Ok(sources)
}

fn cleanup_region_sources(
    entry: &Region,
    data: &Path,
    manifest: &str,
    sources: &[String],
) -> Result<()> {
    ensure!(format::is_hash(manifest), "Invalid published manifest");
    let state = data.join(&entry.id);
    let downloads = data.join(".downloads");
    let release = state.join("output/release.json");
    let marker = data.join(format!(".cleanup-{}.json", entry.id));
    reject_symlinks(&[
        data,
        &state,
        &state.join("output"),
        &release,
        &downloads,
        &marker,
    ])?;
    ensure!(
        !marker.try_exists()?,
        "Cleanup is already pending for this region"
    );
    validate_release(&release, entry, manifest)?;
    let mut names = Vec::new();
    if downloads.try_exists()? {
        for directory in fs::read_dir(&downloads)? {
            let directory = directory?;
            let name = directory.file_name();
            let Some(name) = name.to_str().filter(|name| managed_download(name, entry)) else {
                continue;
            };
            let path = directory.path();
            let url = path.join("source.url");
            reject_symlinks(&[&path, &url])?;
            if path.is_dir()
                && url.is_file()
                && sources.contains(&fs::read_to_string(&url)?.trim().to_owned())
            {
                names.push(name.to_owned());
            }
        }
    }
    names.sort();
    atomic_write(
        &marker,
        &serde_json::to_vec(
            &json!({"region":entry.id,"manifest":manifest,"downloads":names,"sources":sources}),
        )?,
    )?;
    resume_cleanup(entry, data, manifest)
}

fn execute_regions(
    operations: &mut impl RegionalOperations,
    entries: &[Region],
    command: &str,
    data: &Path,
    job: Option<&Path>,
    cleanup: bool,
) -> Result<()> {
    let published = if cleanup {
        operations.published_regions()?
    } else {
        BTreeMap::new()
    };
    let mut failures = Vec::new();
    for (number, entry) in entries.iter().enumerate() {
        println!("[{}/{}] {command} {}", number + 1, entries.len(), entry.id);
        let result = (|| -> Result<()> {
            let remote = published.get(&entry.id);
            let marker = data.join(format!(".cleanup-{}.json", entry.id));
            if marker.try_exists()? || is_symlink(&marker)? {
                ensure!(
                    cleanup,
                    "Region cleanup is incomplete; resume bootstrap with --cleanup"
                );
                resume_cleanup(
                    entry,
                    data,
                    remote.context("Cleanup record has no published region")?,
                )?;
            }
            if cleanup && let Some(manifest) = remote {
                if !data.join(&entry.id).try_exists()? {
                    println!("[{}] Already published; skipping build", entry.id);
                    return Ok(());
                }
                let current = operations.status(entry, data)?;
                if string(&current, "manifest")? == manifest {
                    return cleanup_region(entry, data, manifest);
                }
            }
            if command == "init" {
                crate::network::retry(Duration::from_secs(60), || {
                    operations.initialize(entry, data, job, None)
                })?;
                return Ok(());
            }
            if command == "bootstrap" {
                let next = entries[number + 1..].iter().find(|candidate| {
                    [
                        data.join(&candidate.id),
                        data.join(format!(".cleanup-{}.json", candidate.id)),
                    ]
                    .iter()
                    .all(|path| {
                        fs::symlink_metadata(path)
                            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                    }) && !(cleanup && published.contains_key(&candidate.id))
                });
                if !data.join(&entry.id).try_exists()? {
                    operations.initialize(entry, data, None, next)?;
                } else {
                    operations.start_prefetch(next, data);
                }
            }
            let current = operations.update(entry, data)?;
            operations.publish(Path::new(string(&current, "output")?))?;
            if cleanup {
                let confirmed = operations.published_regions()?;
                let manifest = string(&current, "manifest")?;
                ensure!(
                    confirmed
                        .get(&entry.id)
                        .is_some_and(|value| value == manifest),
                    "Published region does not match the local release; retaining local data"
                );
                cleanup_region(entry, data, manifest)?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            eprintln!("[{}] Failed: {error:#}", entry.id);
            failures.push(entry.id.as_str());
            if cleanup {
                break;
            }
        }
    }
    operations.cancel_prefetch();
    if !failures.is_empty() {
        bail!("Failed regions: {}", failures.join(", "));
    }
    Ok(())
}

fn select_regions(root: &Path, selection: &[String]) -> Result<Vec<Region>> {
    let entries = source::regions(&root.join("config/regions.json"))?;
    if selection == ["all"] {
        return Ok(entries);
    }
    ensure!(
        !selection.is_empty() && !selection.iter().any(|region| region == "all"),
        "Select all or specific regions, not both"
    );
    let mut selected = Vec::new();
    for region in selection {
        let entry = entries
            .iter()
            .find(|entry| &entry.id == region)
            .with_context(|| format!("Region is not configured: {region}"))?;
        if !selected.iter().any(|chosen: &Region| chosen.id == entry.id) {
            selected.push(entry.clone());
        }
    }
    Ok(selected)
}

pub fn submit(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
    mode: &str,
    selection: &[String],
    added: &[Region],
    replace: bool,
) -> Result<String> {
    let mut entries = select_regions(root, selection)?;
    entries.extend(added.iter().cloned());
    let publisher = Publisher::new(runtime, &PublishConfig::from_environment(environment)?)?;
    let client = publisher.coordinator();
    if replace
        && let Some(cancelled) =
            crate::network::retry(Duration::from_secs(60), || client.cancel_active())?
    {
        println!(
            "Cancelled unfinished batch {} ({} regions)",
            cancelled["batchId"].as_str().unwrap_or_default(),
            cancelled["cancelled"]
        );
    }
    let batch = client.start(mode, &entries)?;
    if selection == ["all"] {
        let configured = entries
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<BTreeSet<_>>();
        let missing = crate::network::retry(Duration::from_secs(60), || publisher.read_state())?
            .map(|current| {
                current
                    .regions
                    .into_iter()
                    .map(|release| release.region)
                    .filter(|region| !configured.contains(region.as_str()))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        ensure!(
            missing.is_empty(),
            "Submitted batch {batch}, but published regions are missing from config/regions.json: {}; update this checkout or remove them with osm retire",
            missing.join(", ")
        );
    }
    Ok(batch)
}

fn parse_user_countries(bytes: &[u8]) -> Result<Vec<String>> {
    let payload: UserCountriesPayload =
        serde_json::from_slice(bytes).context("Invalid user countries response JSON")?;
    let mut codes = BTreeSet::new();
    for entry in payload.countries {
        let code = entry.country.trim().to_ascii_uppercase();
        ensure!(
            code.len() == 2 && code.bytes().all(|byte| byte.is_ascii_uppercase()),
            "Invalid country code in user countries response: {}",
            entry.country
        );
        if entry.users > 1 && !matches!(code.as_str(), "CN" | "RU") {
            codes.insert(code);
        }
    }
    Ok(codes.into_iter().collect())
}

fn fetch_user_countries(runtime: &Runtime, environment: &Environment) -> Result<Vec<String>> {
    let token = environment
        .get("OSM_PUBLISH_TOKEN")
        .filter(|value| !value.trim().is_empty())
        .context("Missing OSM_PUBLISH_TOKEN")?;
    ensure!(
        token.chars().count() >= 32 && !token.contains(['\r', '\n']),
        "Invalid OSM_PUBLISH_TOKEN"
    );
    let mut authorization = reqwest::header::HeaderValue::from_str(&format!("Bearer {token}"))
        .context("Invalid OSM_PUBLISH_TOKEN")?;
    authorization.set_sensitive(true);
    let raw_url = environment
        .get("OSM_USER_COUNTRIES_URL")
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(DEFAULT_USER_COUNTRIES_URL);
    let url = reqwest::Url::parse(raw_url).context("Invalid OSM_USER_COUNTRIES_URL")?;
    let local = matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    ensure!(
        (url.scheme() == "https" || (url.scheme() == "http" && local))
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "OSM_USER_COUNTRIES_URL requires HTTPS (or loopback HTTP) without credentials"
    );
    let mut builder = reqwest::blocking::Client::builder()
        .connect_timeout(runtime.connect_timeout)
        .timeout(runtime.metadata_timeout)
        .redirect(Policy::none());
    if local {
        builder = builder.no_proxy();
    }
    let client = builder.build()?;
    let bytes = crate::network::retry(runtime.download_retry_delay, || {
        let response = client
            .get(url.clone())
            .header(reqwest::header::AUTHORIZATION, authorization.clone())
            .send()
            .map_err(crate::network::request)?;
        let status = response.status();
        if crate::network::retryable_status(status) {
            return Err(crate::network::Transient(format!(
                "User countries request failed: HTTP {}",
                status.as_u16()
            ))
            .into());
        }
        ensure!(
            status.is_success(),
            "User countries request rejected: HTTP {}",
            status.as_u16()
        );
        ensure!(
            response
                .content_length()
                .is_none_or(|size| size <= MAX_USER_COUNTRIES_RESPONSE as u64),
            "User countries response is too large"
        );
        let mut body = Vec::new();
        std::io::Read::take(response, MAX_USER_COUNTRIES_RESPONSE as u64 + 1)
            .read_to_end(&mut body)
            .map_err(|error| {
                crate::network::Transient(format!(
                    "User countries response read failed ({:?})",
                    error.kind()
                ))
            })?;
        ensure!(
            body.len() <= MAX_USER_COUNTRIES_RESPONSE,
            "User countries response is too large"
        );
        Ok(body)
    })?;
    parse_user_countries(&bytes)
}

pub fn missing_user_regions(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
) -> Result<Vec<Region>> {
    missing_user_regions_with_catalog(root, runtime, environment, None)
}

fn missing_user_regions_with_catalog(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
    catalog_override: Option<&Path>,
) -> Result<Vec<Region>> {
    let codes = fetch_user_countries(runtime, environment)?;
    if codes.is_empty() {
        return Ok(Vec::new());
    }
    let configured = source::regions(&root.join("config/regions.json"))?;
    let catalog_bytes = match catalog_override {
        Some(path) => fs::read(path)?,
        None => {
            let scratch = root.join(".build/tools/tmp");
            fs::create_dir_all(&scratch)?;
            let work = tempfile::Builder::new()
                .prefix("catalog-")
                .tempdir_in(&scratch)?;
            let catalog_path = work.path().join("index.json");
            let downloader = Downloader::new(runtime)?;
            downloader.download(runtime, INDEX_URL, &catalog_path, Some(64 * 1024 * 1024))?;
            fs::read(&catalog_path)?
        }
    };
    source::resolve_missing_countries(&configured, &catalog_bytes, &codes)
}

fn record_regions(root: &Path, added: &[Region]) -> Result<()> {
    let regions_path = root.join("config/regions.json");
    let mut configured = source::regions(&regions_path)?;
    configured.extend(added.iter().cloned());
    source::write_regions(&regions_path, &configured)
}

pub fn sync_regions(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
    submit: bool,
) -> Result<(Vec<Region>, Option<String>)> {
    let added = missing_user_regions(root, runtime, environment)?;
    if added.is_empty() {
        return Ok((added, None));
    }
    let batch = if submit {
        let publisher = Publisher::new(runtime, &PublishConfig::from_environment(environment)?)?;
        Some(publisher.coordinator().start("update", &added)?)
    } else {
        None
    };
    record_regions(root, &added)?;
    Ok((added, batch))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkPhase {
    Idle,
    Preparing,
    Computing,
    Uploading,
}

#[derive(Default)]
struct ComputeOrder {
    next: usize,
    skipped: BTreeSet<usize>,
}

impl ComputeOrder {
    fn advance(&mut self) {
        self.next += 1;
        while self.skipped.remove(&self.next) {
            self.next += 1;
        }
    }
}

#[derive(Debug)]
struct Yielded;

impl std::fmt::Display for Yielded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Paused prefetch yielded the download queue to a foreground download")
    }
}

impl std::error::Error for Yielded {}

struct PipelineFlow {
    cancelled: Arc<AtomicBool>,
    stopping: Arc<AtomicBool>,
    phases: Mutex<[WorkPhase; 2]>,
    sources_ready: Mutex<[bool; 2]>,
    changed: Condvar,
    claims: Mutex<()>,
    issued: AtomicUsize,
    compute: Mutex<ComputeOrder>,
    compute_changed: Condvar,
    upload: Mutex<()>,
    download: Mutex<()>,
    download_waiting: AtomicUsize,
    retry_streak: AtomicU32,
    controls: Mutex<Vec<Weak<DownloadControl>>>,
    failure: Mutex<Option<anyhow::Error>>,
    cleanup: bool,
}

impl PipelineFlow {
    #[cfg(test)]
    fn new(cleanup: bool) -> Self {
        Self::with_stopping(cleanup, Arc::new(AtomicBool::new(false)))
    }

    fn with_stopping(cleanup: bool, stopping: Arc<AtomicBool>) -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            stopping,
            phases: Mutex::new([WorkPhase::Idle; 2]),
            sources_ready: Mutex::new([false; 2]),
            changed: Condvar::new(),
            claims: Mutex::new(()),
            issued: AtomicUsize::new(0),
            compute: Mutex::new(ComputeOrder::default()),
            compute_changed: Condvar::new(),
            upload: Mutex::new(()),
            download: Mutex::new(()),
            download_waiting: AtomicUsize::new(0),
            retry_streak: AtomicU32::new(0),
            controls: Mutex::new(Vec::new()),
            failure: Mutex::new(None),
            cleanup,
        }
    }

    fn drain(&self) {
        self.stopping.store(true, Ordering::Release);
        let _phases = self
            .phases
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.changed.notify_all();
    }

    fn check(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Acquire)
            && let Some(error) = self.failure.lock().expect("pipeline failure lock").as_ref()
        {
            return Err(crate::network::summary(error, format!("{error:#}")));
        }
        ensure!(
            !self.cancelled.load(Ordering::Acquire),
            "Pipeline stopped after a regional failure"
        );
        Ok(())
    }

    fn stop(&self) {
        self.cancelled.store(true, Ordering::Release);
        for control in self
            .controls
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
        {
            control.cancel();
        }
        let _phases = self
            .phases
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.changed.notify_all();
        let _compute = self
            .compute
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.compute_changed.notify_all();
    }

    fn record_failure(&self, error: anyhow::Error) {
        let mut failure = self.failure.lock().expect("pipeline failure lock");
        if failure.as_ref().is_none_or(|previous| {
            crate::network::retryable(previous) && !crate::network::retryable(&error)
        }) {
            *failure = Some(error);
        }
    }

    fn phase(&self, slot: usize, phase: WorkPhase) {
        if phase == WorkPhase::Preparing {
            self.sources_ready.lock().expect("source readiness lock")[slot] = false;
        }
        self.phases.lock().expect("pipeline phases lock")[slot] = phase;
        self.changed.notify_all();
    }

    fn can_reclaim(&self, slot: usize) -> bool {
        self.cleanup
            && self.phases.lock().expect("pipeline phases lock")[1 - slot] == WorkPhase::Uploading
    }

    fn control(self: &Arc<Self>, slot: usize) -> Arc<DownloadControl> {
        let control = Arc::new(DownloadControl {
            pipeline: Some((Arc::clone(self), slot)),
            ..DownloadControl::default()
        });
        let mut controls = self.controls.lock().expect("download controls lock");
        controls.retain(|control| control.strong_count() != 0);
        controls.push(Arc::downgrade(&control));
        if self.cancelled.load(Ordering::Acquire) {
            control.cancel();
        }
        control
    }

    fn wait(&self, duration: Duration) {
        let phases = self.phases.lock().expect("pipeline phases lock");
        if self.cancelled.load(Ordering::Acquire) {
            return;
        }
        let _ = self
            .changed
            .wait_timeout(phases, duration)
            .expect("pipeline wait");
    }

    fn pause(&self, duration: Duration) {
        let deadline = std::time::Instant::now() + duration;
        let mut phases = self.phases.lock().expect("pipeline phases lock");
        while !self.cancelled.load(Ordering::Acquire) && !self.stopping.load(Ordering::Acquire) {
            let Some(remaining) = deadline
                .checked_duration_since(std::time::Instant::now())
                .filter(|remaining| !remaining.is_zero())
            else {
                break;
            };
            phases = self
                .changed
                .wait_timeout(phases, remaining)
                .expect("pipeline pause")
                .0;
        }
    }

    fn idle(&self, slot: usize) {
        self.sources_ready.lock().expect("source readiness lock")[slot] = true;
        self.phase(slot, WorkPhase::Idle);
    }

    fn foreground_download(&self) -> std::sync::MutexGuard<'_, ()> {
        self.download_waiting.fetch_add(1, Ordering::AcqRel);
        let download = self.download.lock().expect("download lock");
        self.download_waiting.fetch_sub(1, Ordering::AcqRel);
        download
    }

    fn compute_turn(&self, ticket: usize) -> Result<ComputeTurn<'_>> {
        let mut order = self.compute.lock().expect("compute order lock");
        loop {
            self.check()?;
            if order.next == ticket {
                return Ok(ComputeTurn(self));
            }
            order = self
                .compute_changed
                .wait(order)
                .expect("compute order wait");
        }
    }

    fn skip_turn(&self, ticket: usize) {
        let mut order = self
            .compute
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if order.next == ticket {
            order.advance();
        } else {
            order.skipped.insert(ticket);
        }
        self.compute_changed.notify_all();
    }
}

struct ComputeTurn<'a>(&'a PipelineFlow);

impl Drop for ComputeTurn<'_> {
    fn drop(&mut self) {
        self.0
            .compute
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .advance();
        self.0.compute_changed.notify_all();
    }
}

enum WorkClaim<T> {
    Task(T),
    Idle {
        done: bool,
        failed: usize,
        retry: Duration,
    },
}

struct StopOnPanic<'a>(&'a PipelineFlow);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.stop();
        }
    }
}

trait WorkOperations: Sync {
    type Task: Send;
    type Output;

    fn claim(&self, slot: u8) -> Result<WorkClaim<Self::Task>>;
    fn region<'a>(&self, task: &'a Self::Task) -> &'a str;
    fn prepare(&self, task: &mut Self::Task, flow: &Arc<PipelineFlow>, slot: usize) -> Result<()>;
    fn ready(&self, task: &Self::Task) -> Result<()>;
    fn compute(
        &self,
        task: &mut Self::Task,
        flow: &Arc<PipelineFlow>,
        slot: usize,
    ) -> Result<Self::Output>;
    fn publish(
        &self,
        task: &Self::Task,
        output: &Self::Output,
        cancelled: &AtomicBool,
    ) -> Result<()>;
    fn cleanup(&self, task: &Self::Task, output: &Self::Output) -> Result<()>;
    fn release(
        &self,
        task: &mut Self::Task,
        outcome: dispatch::ReleaseOutcome,
        error: &anyhow::Error,
    ) -> Result<()>;
    fn failed(&self, _task: &Self::Task) -> bool {
        false
    }
}

#[cfg(test)]
fn execute_work(
    operations: &impl WorkOperations,
    once: bool,
    cleanup: bool,
    retry_delay: Duration,
    contacted: &AtomicBool,
) -> Result<()> {
    execute_work_with_stopping(
        operations,
        once,
        cleanup,
        retry_delay,
        contacted,
        Arc::new(AtomicBool::new(false)),
        |_| {},
    )
}

struct Shutdown {
    stopping: Arc<AtomicBool>,
    flow: Mutex<Weak<PipelineFlow>>,
}

impl Shutdown {
    fn attach(&self, flow: &Arc<PipelineFlow>) {
        *self.flow.lock().unwrap_or_else(|error| error.into_inner()) = Arc::downgrade(flow);
    }

    fn drain(&self) {
        self.stopping.store(true, Ordering::Release);
        let flow = self
            .flow
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .upgrade();
        if let Some(flow) = flow {
            flow.drain();
        }
    }
}

fn spawn_shutdown_listener(shutdown: Arc<Shutdown>) {
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    let _ = std::thread::Builder::new()
        .name("osm-signal".into())
        .spawn(move || {
            runtime.block_on(async move {
                use tokio::signal::unix::{SignalKind, signal};
                let Ok(mut terminate) = signal(SignalKind::terminate()) else {
                    return;
                };
                let Ok(mut interrupt) = signal(SignalKind::interrupt()) else {
                    return;
                };
                loop {
                    let name = tokio::select! {
                        _ = terminate.recv() => "SIGTERM",
                        _ = interrupt.recv() => "SIGINT",
                    };
                    if shutdown.stopping.load(Ordering::Acquire) {
                        progress::message(&format!(
                            "Received {name} again; exiting before active regional tasks finish"
                        ));
                        std::process::exit(130);
                    }
                    progress::message(&format!(
                        "Received {name}; finishing active regional tasks before exit"
                    ));
                    shutdown.drain();
                }
            });
        });
}

fn execute_work_with_stopping(
    operations: &impl WorkOperations,
    once: bool,
    cleanup: bool,
    retry_delay: Duration,
    contacted: &AtomicBool,
    stopping: Arc<AtomicBool>,
    attach: impl FnOnce(&Arc<PipelineFlow>),
) -> Result<()> {
    let flow = Arc::new(PipelineFlow::with_stopping(cleanup, stopping));
    attach(&flow);
    std::thread::scope(|scope| {
        let mut workers = Vec::new();
        for slot in 0..2 {
            let flow = Arc::clone(&flow);
            workers.push(scope.spawn(move || -> Result<()> {
                let _stop_on_panic = StopOnPanic(&flow);
                loop {
                    let (claim, ticket) = {
                        let _claim = flow.claims.lock().expect("claim lock");
                        if flow.check().is_err() || flow.stopping.load(Ordering::Acquire) {
                            return Ok(());
                        }
                        match operations.claim(slot as u8) {
                            Ok(claim) => {
                                contacted.store(true, Ordering::Release);
                                let ticket = if matches!(&claim, WorkClaim::Task(_)) {
                                    Some(flow.issued.fetch_add(1, Ordering::Relaxed))
                                } else { None };
                                (claim, ticket)
                            },
                            Err(error) => {
                                flow.record_failure(crate::network::summary(&error, format!("{error:#}")));
                                flow.stop();
                                return Err(error);
                            }
                        }
                    };
                    let mut task = match claim {
                        WorkClaim::Task(task) => task,
                        WorkClaim::Idle { done, failed, retry } => {
                            if flow.stopping.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            if once && done {
                                if failed != 0 {
                                    flow.stop();
                                    bail!("Batch has {failed} failed regions; inspect osm jobs and submit a retry batch");
                                }
                                return Ok(());
                            }
                            flow.wait(retry);
                            continue;
                        }
                    };
                    let region = operations.region(&task).to_owned();
                    let _label = progress::region(&region);
                    let ticket = ticket.expect("Claimed task has a compute ticket");
                    let mut turned = false;
                    flow.phase(slot, WorkPhase::Preparing);
                    let result = (|| -> Result<()> {
                        flow.check()?;
                        operations.prepare(&mut task, &flow, slot)?;
                        let output = {
                            let _compute = flow.compute_turn(ticket)?;
                            turned = true;
                            let mut waiting = false;
                            loop {
                                flow.check()?;
                                let reclaimable = flow.can_reclaim(slot);
                                match operations.ready(&task) {
                                    Ok(()) => break,
                                    Err(error) if reclaimable => {
                                        if !waiting {
                                            progress::message(&format!("Waiting for publication cleanup: {error}"));
                                            waiting = true;
                                        }
                                        flow.wait(Duration::from_secs(1));
                                    }
                                    Err(error) => return Err(error),
                                }
                            }
                            flow.phase(slot, WorkPhase::Computing);
                            let output = operations.compute(&mut task, &flow, slot)?;
                            flow.phase(slot, WorkPhase::Uploading);
                            output
                        };
                        let _upload = flow.upload.lock().expect("upload lock");
                        flow.check()?;
                        operations.publish(&task, &output, &flow.cancelled)?;
                        flow.retry_streak.store(0, Ordering::Release);
                        if cleanup {
                            operations.cleanup(&task, &output)?;
                        }
                        progress::message("Published");
                        Ok(())
                    })();
                    if let Err(error) = result {
                        let cancelled = flow.cancelled.load(Ordering::Acquire);
                        if !cancelled && crate::network::retryable(&error) {
                            if !turned {
                                flow.skip_turn(ticket);
                            }
                            if let Err(release_error) = operations.release(&mut task, dispatch::ReleaseOutcome::Retry, &error) {
                                progress::message(&format!("Could not release task: {release_error:#}"));
                            }
                            drop(task);
                            flow.idle(slot);
                            if flow.stopping.load(Ordering::Acquire) {
                                return Ok(());
                            }
                            let delay = crate::network::retry_delay(&error, retry_delay, flow.retry_streak.fetch_add(1, Ordering::AcqRel));
                            progress::message(&format!("Region {region} returned for retry: {error:#}; next claim in {}s", delay.as_secs()));
                            flow.pause(delay);
                            continue;
                        }
                        let sibling_cancelled = cancelled && !operations.failed(&task);
                        let outcome = if crate::network::retryable(&error) || sibling_cancelled {
                            dispatch::ReleaseOutcome::Retry
                        } else {
                            dispatch::ReleaseOutcome::Failed
                        };
                        if !sibling_cancelled {
                            flow.record_failure(crate::network::summary(&error, format!("Region {region} failed: {error:#}")));
                        }
                        flow.stop();
                        if let Err(release_error) = operations.release(&mut task, outcome, &error) {
                            progress::message(&format!("Could not release task: {release_error:#}"));
                        }
                        return Err(error.context(format!("Region {region} failed")));
                    }
                    flow.phase(slot, WorkPhase::Idle);
                }
            }));
        }
        let mut errors = Vec::new();
        for worker in workers {
            match worker.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => errors.push(format!("{error:#}")),
                Err(_) => {
                    flow.record_failure(anyhow::anyhow!("Regional worker panicked"));
                    flow.stop();
                    errors.push("Regional worker panicked".into());
                }
            }
        }
        if let Some(failure) = flow.failure.lock().expect("pipeline failure lock").take() {
            return Err(failure);
        }
        ensure!(errors.is_empty(), "{}", errors.join("; "));
        Ok(())
    })
}

#[cfg(test)]
fn wait_for_work(
    operations: &impl WorkOperations,
    once: bool,
    cleanup: bool,
    retry_delay: Duration,
    mut sleep: impl FnMut(Duration),
) -> Result<()> {
    wait_for_work_with_stopping(
        operations,
        once,
        cleanup,
        retry_delay,
        Arc::new(AtomicBool::new(false)),
        |_, duration| sleep(duration),
        |_| {},
    )
}

fn wait_for_work_with_stopping(
    operations: &impl WorkOperations,
    once: bool,
    cleanup: bool,
    retry_delay: Duration,
    stopping: Arc<AtomicBool>,
    mut sleep: impl FnMut(&AtomicBool, Duration),
    mut attach: impl FnMut(&Arc<PipelineFlow>),
) -> Result<()> {
    let contacted = AtomicBool::new(false);
    let mut attempt = 0_u32;
    loop {
        if stopping.load(Ordering::Acquire) {
            return Ok(());
        }
        match execute_work_with_stopping(
            operations,
            once,
            cleanup,
            retry_delay,
            &contacted,
            Arc::clone(&stopping),
            &mut attach,
        ) {
            Err(error) if crate::network::retryable(&error) => {
                if stopping.load(Ordering::Acquire) {
                    return Ok(());
                }
                if contacted.swap(false, Ordering::AcqRel) {
                    attempt = 0;
                }
                let delay = crate::network::retry_delay(&error, retry_delay, attempt);
                progress::message(&format!(
                    "Network unavailable: {error:#}; retrying work in {}s",
                    delay.as_secs()
                ));
                sleep(&stopping, delay);
                attempt = attempt.saturating_add(1);
            }
            result => return result,
        }
    }
}

struct ClaimedRegion {
    lease: dispatch::Lease,
    prefetch: Option<Prefetch>,
    download_control: Option<Arc<DownloadControl>>,
    catalog: Option<tempfile::TempDir>,
    guard: Option<dispatch::Guard>,
}

struct CloudWork<'a> {
    runtime: &'a Runtime,
    environment: &'a Environment,
    scratch: PathBuf,
    device: String,
    publisher: Publisher,
    client: dispatch::Client,
    cleanup: bool,
    fallbacks: Vec<FallbackSource>,
}

impl CloudWork<'_> {
    fn sources(&self, task: &ClaimedRegion) -> Result<Vec<String>> {
        let entry = Region {
            id: task.lease.region.clone(),
            extract: task.lease.extract.clone(),
        };
        let mut sources = vec![entry.source_url()];
        if let Some(fallback) = source::fallback_for(&self.fallbacks, &entry) {
            sources.push(fallback.identity().source_url()?);
        }
        Ok(sources)
    }
}

fn idle_poll(done: bool, retry_after_seconds: u64) -> Duration {
    if done {
        FINISHED_BATCH_POLL
    } else {
        Duration::from_secs(retry_after_seconds.clamp(1, 60))
    }
}

fn retained_source(source: &SourceIdentity) -> &'static str {
    match source.provider {
        SourceProvider::Geofabrik => "pending-geofabrik",
        SourceProvider::OsmFrance => "pending-osm-fr",
    }
}

fn select_candidate(work: &Path, entry: &Region, source: &SourceIdentity) -> Result<()> {
    let candidate = work.join(&entry.id);
    reject_symlinks(&[work, &candidate])?;
    if candidate.try_exists()? {
        let identity = incremental::source_identity(&candidate)?;
        if &identity == source {
            return Ok(());
        }
        let retained = work.join(retained_source(&identity));
        reject_symlinks(&[&retained])?;
        ensure!(
            !retained.try_exists()?,
            "Conflicting unpublished source candidates"
        );
        fs::rename(&candidate, &retained)?;
        sync_directory(work)?;
    }
    let retained = work.join(retained_source(source));
    reject_symlinks(&[&retained])?;
    if retained.try_exists()? {
        ensure!(
            incremental::source_identity(&retained)? == *source,
            "Retained candidate source changed"
        );
        fs::rename(&retained, &candidate)?;
        sync_directory(work)?;
    }
    Ok(())
}

fn finish_candidate(data: &Path, entry: &Region, manifest: &str, sources: &[String]) -> Result<()> {
    validate_release(
        &data.join(&entry.id).join("output/release.json"),
        entry,
        manifest,
    )?;
    let work = data.join(".candidates").join(&entry.id);
    let downloads = work.join(".downloads");
    reject_symlinks(&[&data.join(".candidates"), &work, &downloads])?;
    ensure!(
        !work.join(&entry.id).try_exists()?,
        "Unpublished candidate must be retained"
    );
    for name in ["pending-geofabrik", "pending-osm-fr"] {
        let state = work.join(name);
        reject_symlinks(&[&state])?;
        if state.try_exists()? {
            let identity = incremental::source_identity(&state)?;
            ensure!(
                sources.contains(&identity.source_url()?),
                "Retained candidate is not an approved regional source"
            );
            let release: Value =
                serde_json::from_slice(&fs::read(state.join("output/release.json"))?)?;
            ensure!(
                release["region"].as_str() == Some(&entry.id),
                "Retained candidate region changed"
            );
            fs::remove_dir_all(state)?;
        }
    }
    if downloads.try_exists()? {
        for directory in fs::read_dir(&downloads)? {
            let directory = directory?;
            let name = directory.file_name();
            if !name
                .to_str()
                .is_some_and(|name| managed_download(name, entry))
            {
                continue;
            }
            let path = directory.path();
            let url = path.join("source.url");
            reject_symlinks(&[&path, &url])?;
            if url.try_exists()? && sources.contains(&fs::read_to_string(&url)?.trim().to_owned()) {
                fs::remove_dir_all(path)?;
            }
        }
        sync_directory(&downloads)?;
    }
    sync_directory(&work)
}

impl WorkOperations for CloudWork<'_> {
    type Task = ClaimedRegion;
    type Output = Value;

    fn claim(&self, slot: u8) -> Result<WorkClaim<Self::Task>> {
        let local_regions = fs::read_dir(&self.runtime.data_dir)?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                (format::is_region(&name) && entry.path().join("state.sqlite").is_file())
                    .then_some(name)
            })
            .collect::<Vec<_>>();
        let claim = self.client.claim(&self.device, &local_regions, slot)?;
        Ok(match claim.lease {
            Some(lease) => WorkClaim::Task(ClaimedRegion {
                lease,
                guard: None,
                catalog: None,
                prefetch: None,
                download_control: None,
            }),
            None => {
                let done = claim.pending == 0 && claim.running == 0;
                WorkClaim::Idle {
                    done,
                    failed: claim.failed,
                    retry: idle_poll(done, claim.retry_after_seconds),
                }
            }
        })
    }

    fn region<'a>(&self, task: &'a Self::Task) -> &'a str {
        &task.lease.region
    }

    fn prepare(&self, task: &mut Self::Task, flow: &Arc<PipelineFlow>, slot: usize) -> Result<()> {
        task.guard = Some(dispatch::Guard::start(
            self.client.clone(),
            task.lease.clone(),
        )?);
        let entry = Region {
            id: task.lease.region.clone(),
            extract: task.lease.extract.clone(),
        };
        progress::message(&format!("Claimed generation {}", task.lease.generation));
        let data = &self.runtime.data_dir;
        let promotion = data
            .join(".candidates")
            .join(&entry.id)
            .join("promotion.json");
        let candidate = data.join(".candidates").join(&entry.id).join(&entry.id);
        if promotion.try_exists()?
            || is_symlink(&promotion)?
            || candidate.parent().is_some_and(Path::is_dir)
        {
            let remote = self.publisher.read_state()?;
            let manifest = remote
                .as_ref()
                .and_then(|state| {
                    state
                        .regions
                        .iter()
                        .find(|region| region.region == entry.id)
                })
                .map(|region| region.manifest.as_str());
            crate::promotion::recover(data, &entry.id, manifest)?;
            if let Some(manifest) = manifest
                && candidate.try_exists()?
                && validate_release(&candidate.join("output/release.json"), &entry, manifest)
                    .is_ok()
            {
                crate::promotion::promote(data, &entry.id, manifest)?;
            }
            if let Some(manifest) = manifest
                && !candidate.try_exists()?
                && validate_release(
                    &data.join(&entry.id).join("output/release.json"),
                    &entry,
                    manifest,
                )
                .is_ok()
            {
                finish_candidate(data, &entry, manifest, &self.sources(task)?)?;
            }
        }
        let marker = data.join(format!(".cleanup-{}.json", entry.id));
        if marker.try_exists()? || is_symlink(&marker)? {
            ensure!(
                self.cleanup,
                "Region cleanup is incomplete; resume work with --cleanup"
            );
            let published = self
                .publisher
                .read_state()?
                .context("Cleanup record has no published state")?;
            let manifest = &published
                .regions
                .iter()
                .find(|region| region.region == entry.id)
                .context("Cleanup record has no published region")?
                .manifest;
            resume_cleanup(&entry, data, manifest)?;
        }
        let catalog = tempfile::Builder::new()
            .prefix("catalog-")
            .tempdir_in(&self.scratch)?;
        flow.check()?;
        if !data.join(&entry.id).try_exists()?
            && !candidate.try_exists()?
            && retained_download(
                data,
                &entry,
                &SourceIdentity::from_replication_url(&entry.updates_url())?,
            )?
            .is_none()
        {
            let control = flow.control(slot);
            task.prefetch = Some(Prefetch::controlled(
                self.runtime,
                &entry,
                &catalog.path().join("index.json"),
                data,
                Arc::clone(&control),
                source::fallback_for(&self.fallbacks, &entry).is_some(),
            ));
            task.download_control = Some(control);
        } else if source::fallback_for(&self.fallbacks, &entry).is_none() {
            flow.sources_ready.lock().expect("source readiness lock")[slot] = true;
        }
        task.catalog = Some(catalog);
        Ok(())
    }

    fn ready(&self, task: &Self::Task) -> Result<()> {
        let minimum = if self
            .runtime
            .data_dir
            .join(&task.lease.region)
            .try_exists()?
        {
            self.runtime.min_free_gib
        } else {
            self.runtime.start_free_gib.max(self.runtime.min_free_gib)
        };
        disk_check(&self.runtime.data_dir, minimum)?;
        disk_check(&self.scratch, minimum)
    }

    fn compute(
        &self,
        task: &mut Self::Task,
        flow: &Arc<PipelineFlow>,
        slot: usize,
    ) -> Result<Value> {
        let guard = task
            .guard
            .as_ref()
            .context("Missing regional lease guard")?;
        let entry = Region {
            id: task.lease.region.clone(),
            extract: task.lease.extract.clone(),
        };
        let mut downloader = Downloader::new(self.runtime)?;
        let control = flow.control(slot);
        control.consume();
        downloader.control = Some(control);
        let mut operations = Operations {
            runtime: self.runtime,
            environment: self.environment,
            scratch: &self.scratch,
            downloader,
            catalog: task
                .catalog
                .as_ref()
                .context("Missing regional catalog")?
                .path()
                .join("index.json"),
            publisher: None,
            lease: Some(guard),
            prefetch: task.prefetch.take(),
            source: None,
        };
        guard.lease()?;
        let data = &self.runtime.data_dir;
        let fallback = source::fallback_for(&self.fallbacks, &entry);
        let active = data.join(&entry.id);
        let candidates = data.join(".candidates").join(&entry.id);
        reject_symlinks(&[data, &data.join(".candidates"), &candidates, &active])?;
        if active.try_exists()? {
            let identity = incremental::source_identity(&active)?;
            if identity.provider == SourceProvider::OsmFrance {
                let source = fallback.context("Active source has no approved fallback mapping")?;
                ensure!(
                    identity == source.identity(),
                    "Active source no longer matches its approved mapping"
                );
                operations.source = Some(source);
            }
        }
        let initial_data = if active.try_exists()? || !candidates.join(&entry.id).try_exists()? {
            data
        } else {
            &candidates
        };
        let result = (|| {
            if !initial_data.join(&entry.id).try_exists()? {
                operations.initialize(&entry, initial_data, None, None)?;
            } else if initial_data == &candidates {
                let identity = incremental::source_identity(&candidates.join(&entry.id))?;
                operations.source = match identity.provider {
                    SourceProvider::Geofabrik => None,
                    SourceProvider::OsmFrance => {
                        Some(fallback.context("Candidate source has no approved mapping")?)
                    }
                };
            }
            flow.check()?;
            guard.lease()?;
            operations.update(&entry, initial_data)
        })();
        let result = match result {
            Err(error) if crate::network::retryable(&error) && fallback.is_some() => {
                flow.check()?;
                guard.lease()?;
                operations.downloader.check_cancelled()?;
                operations.prefetch = None;
                operations.source = if operations.source.is_some() {
                    None
                } else {
                    fallback
                };
                fs::create_dir_all(&candidates)?;
                let candidate = candidates.join(&entry.id);
                select_candidate(&candidates, &entry, &operations.identity(&entry)?)?;
                if !candidate.try_exists()? {
                    progress::message(
                        "Source retries exhausted; building an isolated alternate candidate",
                    );
                    operations.initialize(&entry, &candidates, None, None)?;
                }
                operations.update(&entry, &candidates)
            }
            other => other,
        }
        .map_err(crate::network::source_failure)?;
        // ponytail: approved failover regions defer peer prefetch until compute finishes; add preemption only if throughput requires it.
        flow.sources_ready.lock().expect("source readiness lock")[slot] = true;
        flow.changed.notify_all();
        Ok(result)
    }

    fn publish(&self, task: &Self::Task, output: &Value, cancelled: &AtomicBool) -> Result<()> {
        let lease = task
            .guard
            .as_ref()
            .context("Missing regional lease guard")?
            .lease()?;
        let mut reporter = ProgressReporter::default();
        self.publisher.publish_with_cancel(
            Path::new(string(output, "output")?),
            &lease,
            cancelled,
            |event| reporter.update(event),
        )?;
        let candidate = self
            .runtime
            .data_dir
            .join(".candidates")
            .join(&task.lease.region)
            .join(&task.lease.region);
        if Path::new(string(output, "output")?).starts_with(&candidate) {
            crate::promotion::promote(
                &self.runtime.data_dir,
                &task.lease.region,
                string(output, "manifest")?,
            )?;
            finish_candidate(
                &self.runtime.data_dir,
                &Region {
                    id: task.lease.region.clone(),
                    extract: task.lease.extract.clone(),
                },
                string(output, "manifest")?,
                &self.sources(task)?,
            )?;
        }
        Ok(())
    }

    fn cleanup(&self, task: &Self::Task, output: &Value) -> Result<()> {
        cleanup_region_sources(
            &Region {
                id: task.lease.region.clone(),
                extract: task.lease.extract.clone(),
            },
            &self.runtime.data_dir,
            string(output, "manifest")?,
            &self.sources(task)?,
        )
    }

    fn release(
        &self,
        task: &mut Self::Task,
        outcome: dispatch::ReleaseOutcome,
        error: &anyhow::Error,
    ) -> Result<()> {
        task.prefetch = None;
        self.client.release(&task.lease, outcome, error)
    }

    fn failed(&self, task: &Self::Task) -> bool {
        task.download_control
            .as_ref()
            .is_some_and(|control| control.failed.load(Ordering::Acquire))
            || task
                .guard
                .as_ref()
                .is_some_and(|guard| guard.lease().is_err())
    }
}

pub fn work(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
    once: bool,
    cleanup: bool,
) -> Result<()> {
    let data = &runtime.data_dir;
    fs::create_dir_all(data)?;
    let device = dispatch::device_id(data)?;
    let publisher = Publisher::new(runtime, &PublishConfig::from_environment(environment)?)?;
    let client = publisher.coordinator();
    let scratch = root.join(".build/tools/tmp");
    fs::create_dir_all(&scratch)?;
    sweep_interrupted(data, &scratch)?;
    println!("Device {device}: waiting for regional tasks");
    let shutdown = Arc::new(Shutdown {
        stopping: Arc::new(AtomicBool::new(false)),
        flow: Mutex::new(Weak::new()),
    });
    spawn_shutdown_listener(Arc::clone(&shutdown));
    wait_for_work_with_stopping(
        &CloudWork {
            runtime,
            environment,
            scratch,
            device,
            publisher,
            client,
            cleanup,
            fallbacks: source::fallback_sources(
                &root.join("config/fallback-sources.json"),
                &source::regions(&root.join("config/regions.json"))?,
            )?,
        },
        once,
        cleanup,
        Duration::from_secs(60),
        Arc::clone(&shutdown.stopping),
        |stopping, duration| {
            let deadline = std::time::Instant::now() + duration;
            while !stopping.load(Ordering::Acquire) {
                let Some(remaining) = deadline
                    .checked_duration_since(std::time::Instant::now())
                    .filter(|remaining| !remaining.is_zero())
                else {
                    break;
                };
                thread::sleep(remaining.min(Duration::from_millis(100)));
            }
        },
        |flow| shutdown.attach(flow),
    )
}

pub fn build(
    root: &Path,
    runtime: &Runtime,
    selection: &str,
    job: Option<&Path>,
) -> Result<PathBuf> {
    let entry = source::regions(&root.join("config/regions.json"))?
        .into_iter()
        .find(|entry| entry.id == selection)
        .with_context(|| format!("Region is not configured: {selection}"))?;
    let scratch = root.join(".build/tools/tmp");
    fs::create_dir_all(&runtime.data_dir)?;
    fs::create_dir_all(&scratch)?;
    let minimum = if job.is_some() {
        runtime.min_free_gib
    } else {
        runtime.start_free_gib
    };
    disk_check(&runtime.data_dir, minimum)?;
    disk_check(&scratch, minimum)?;
    let (input, work) = match job {
        Some(input) => {
            let input = input.canonicalize()?;
            ensure!(
                fs::read_to_string(input.join("source.url"))?.trim() == entry.source_url(),
                "Downloaded job does not match the configured regional source"
            );
            for name in ["source.osm.pbf", "source.md5", "coverage.json"] {
                ensure!(
                    input.join(name).is_file(),
                    "Missing {}",
                    input.join(name).display()
                );
            }
            let work = tempfile::Builder::new()
                .prefix("rebuild-")
                .tempdir_in(&input)?
                .keep();
            (input, work)
        }
        None => {
            let builds = runtime.data_dir.join(".builds").join(&entry.id);
            fs::create_dir_all(&builds)?;
            let work = tempfile::Builder::new()
                .prefix(&chrono::Utc::now().format("%Y%m%dT%H%M%SZ-").to_string())
                .tempdir_in(&builds)?
                .keep();
            let downloader = Downloader::new(runtime)?;
            let catalog = work.join("index.json");
            downloader.download(runtime, INDEX_URL, &catalog, Some(64 * 1024 * 1024))?;
            downloader.source_snapshot(runtime, &entry, &catalog, &work)?;
            (work.clone(), work)
        }
    };
    let metadata = source::stamp(
        &input.join("source.osm.pbf"),
        &input.join("source.md5"),
        &entry.updates_url(),
    )?;
    atomic_write(
        &work.join("source.json"),
        &serde_json::to_vec_pretty(&json!({
            "sourceTimestamp":metadata.timestamp,"sourceSequence":metadata.sequence,"sourceSHA256":metadata.sha256,
        }))?,
    )?;
    disk_check(&runtime.data_dir, runtime.min_free_gib)?;
    disk_check(&scratch, runtime.min_free_gib)?;
    let output = work.join("output");
    build::run(
        &build::BuildOptions {
            input: input.join("source.osm.pbf"),
            coverage: input.join("coverage.json"),
            region: entry.id,
            source_timestamp: metadata.timestamp,
            source_sequence: Some(metadata.sequence),
            source_sha256: metadata.sha256,
            output: output.clone(),
            scratch,
        },
        &runtime.compute_options(),
    )?;
    disk_check(&runtime.data_dir, runtime.min_free_gib)?;
    Ok(output)
}

pub fn run(
    root: &Path,
    runtime: &Runtime,
    environment: &Environment,
    command: &str,
    selection: &[String],
    job: Option<&Path>,
    cleanup: bool,
) -> Result<()> {
    ensure!(
        matches!(command, "init" | "bootstrap" | "update"),
        "Unknown pipeline command: {command}"
    );
    ensure!(
        !cleanup || command == "bootstrap",
        "--cleanup is only supported by bootstrap"
    );
    ensure!(
        job.is_none() || command == "init",
        "Only init accepts an existing downloaded job"
    );
    ensure!(
        command != "init" || (selection.len() == 1 && selection[0] != "all"),
        "init requires one region; use bootstrap all for the initial batch"
    );
    let entries = select_regions(root, selection)?;
    if command != "init" {
        let publisher = Publisher::new(runtime, &PublishConfig::from_environment(environment)?)?;
        if cleanup {
            for entry in &entries {
                let marker = runtime.data_dir.join(format!(".cleanup-{}.json", entry.id));
                if marker.try_exists()? || is_symlink(&marker)? {
                    let current = publisher
                        .read_state()?
                        .context("Cleanup record has no published state")?;
                    let release = current
                        .regions
                        .iter()
                        .find(|region| region.region == entry.id)
                        .context("Cleanup record has no published region")?;
                    resume_cleanup(entry, &runtime.data_dir, &release.manifest)?;
                }
            }
        }
        let batch = publisher.coordinator().start(command, &entries)?;
        println!("Submitted batch: {batch}");
        return work(root, runtime, environment, true, cleanup);
    }
    let data = &runtime.data_dir;
    if cleanup {
        reject_symlinks(&[data])?;
    }
    fs::create_dir_all(data)?;
    let data = data.canonicalize()?;
    let scratch = root.join(".build/tools/tmp");
    fs::create_dir_all(&scratch)?;
    let work = tempfile::Builder::new()
        .prefix("catalog-")
        .tempdir_in(&scratch)?;
    let mut operations = Operations {
        runtime,
        environment,
        scratch: &scratch,
        downloader: Downloader::new(runtime)?,
        catalog: work.path().join("index.json"),
        publisher: None,
        lease: None,
        prefetch: None,
        source: None,
    };
    if cleanup {
        operations.publisher()?;
    }
    if command != "init" || job.is_none() {
        operations.downloader.download(
            runtime,
            INDEX_URL,
            &operations.catalog,
            Some(64 * 1024 * 1024),
        )?;
    }
    println!(
        "Regions run one at a time; compute worker limit: {}",
        runtime.compute_workers
    );
    execute_regions(&mut operations, &entries, command, &data, job, cleanup)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime() -> Runtime {
        Runtime::load(
            Path::new(env!("CARGO_MANIFEST_DIR")),
            &Environment::default(),
        )
        .unwrap()
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ScheduleCase {
        Overlap,
        LowDisk,
        UploadFailure,
        ComputeOrder,
        RetryUpload,
        RetryPrepare,
    }

    #[derive(Default)]
    struct ScheduleState {
        next: usize,
        active: usize,
        maximum: usize,
        computes: usize,
        uploads: usize,
        events: Vec<String>,
    }

    struct ScheduleOperations {
        case: ScheduleCase,
        state: Mutex<ScheduleState>,
        changed: Condvar,
    }

    impl ScheduleOperations {
        fn new(case: ScheduleCase) -> Self {
            Self {
                case,
                state: Mutex::new(ScheduleState::default()),
                changed: Condvar::new(),
            }
        }

        fn event(&self, event: &str) {
            self.state.lock().unwrap().events.push(event.into());
            self.changed.notify_all();
        }

        fn wait_for(&self, event: &str) {
            let state = self.state.lock().unwrap();
            let (state, timed) = self
                .changed
                .wait_timeout_while(state, Duration::from_secs(5), |state| {
                    !state.events.iter().any(|value| value == event)
                })
                .unwrap();
            assert!(
                !timed.timed_out(),
                "Missing {event}; events: {:?}",
                state.events
            );
        }
    }

    impl WorkOperations for ScheduleOperations {
        type Task = &'static str;
        type Output = ();

        fn claim(&self, _slot: u8) -> Result<WorkClaim<Self::Task>> {
            let mut state = self.state.lock().unwrap();
            let total = if self.case == ScheduleCase::LowDisk {
                2
            } else {
                3
            };
            if state.next == total {
                return Ok(WorkClaim::Idle {
                    done: state.active == 0,
                    failed: 0,
                    retry: Duration::from_millis(10),
                });
            }
            let region = ["a", "b", "c"][state.next];
            state.next += 1;
            state.active += 1;
            state.maximum = state.maximum.max(state.active);
            assert!(state.active <= 2);
            state.events.push(format!("claim:{region}"));
            self.changed.notify_all();
            Ok(WorkClaim::Task(region))
        }

        fn region<'a>(&self, task: &'a Self::Task) -> &'a str {
            task
        }

        fn prepare(
            &self,
            task: &mut Self::Task,
            _flow: &Arc<PipelineFlow>,
            _slot: usize,
        ) -> Result<()> {
            if *task == "b" {
                self.wait_for("compute:a");
            }
            self.event(&format!("prepare:{task}"));
            if *task == "b" && self.case == ScheduleCase::ComputeOrder {
                self.wait_for("claim:c");
            }
            if *task == "b" && self.case == ScheduleCase::RetryPrepare {
                return Err(crate::network::Transient("Injected catalog timeout".into()).into());
            }
            Ok(())
        }

        fn ready(&self, task: &Self::Task) -> Result<()> {
            if *task == "b"
                && self.case == ScheduleCase::LowDisk
                && !self
                    .state
                    .lock()
                    .unwrap()
                    .events
                    .iter()
                    .any(|event| event == "cleanup:a")
            {
                self.event("wait:b");
                bail!("Injected insufficient disk space");
            }
            Ok(())
        }

        fn compute(
            &self,
            task: &mut Self::Task,
            flow: &Arc<PipelineFlow>,
            _slot: usize,
        ) -> Result<()> {
            {
                let mut state = self.state.lock().unwrap();
                state.computes += 1;
                assert_eq!(state.computes, 1);
            }
            self.event(&format!("compute:{task}"));
            if *task == "a" {
                self.wait_for("prepare:b");
            } else if *task == "b" {
                match self.case {
                    ScheduleCase::Overlap => {
                        self.wait_for("upload:a");
                        if !flow.stopping.load(Ordering::Acquire) {
                            self.wait_for("prepare:c");
                        }
                    }
                    ScheduleCase::LowDisk => self.wait_for("cleanup:a"),
                    ScheduleCase::UploadFailure => {
                        let deadline = std::time::Instant::now() + Duration::from_secs(5);
                        while !flow.cancelled.load(Ordering::Acquire) {
                            assert!(
                                std::time::Instant::now() < deadline,
                                "Publication failure did not stop computation scheduling"
                            );
                            flow.wait(Duration::from_millis(10));
                        }
                    }
                    ScheduleCase::ComputeOrder
                    | ScheduleCase::RetryUpload
                    | ScheduleCase::RetryPrepare => {}
                }
            } else if *task == "c" && self.case == ScheduleCase::ComputeOrder {
                self.wait_for("computed:b");
            }
            self.event(&format!("computed:{task}"));
            self.state.lock().unwrap().computes -= 1;
            Ok(())
        }

        fn publish(&self, task: &Self::Task, _output: &(), _cancelled: &AtomicBool) -> Result<()> {
            {
                let mut state = self.state.lock().unwrap();
                state.uploads += 1;
                assert_eq!(state.uploads, 1);
            }
            self.event(&format!("upload:{task}"));
            if *task == "a"
                && !matches!(
                    self.case,
                    ScheduleCase::ComputeOrder | ScheduleCase::RetryPrepare
                )
            {
                self.wait_for(if self.case == ScheduleCase::LowDisk {
                    "wait:b"
                } else {
                    "compute:b"
                });
            }
            self.state.lock().unwrap().uploads -= 1;
            ensure!(
                *task != "a" || self.case != ScheduleCase::UploadFailure,
                "Injected upload failure"
            );
            if *task == "a" && self.case == ScheduleCase::RetryUpload {
                return Err(crate::network::Transient("Injected upload timeout".into()).into());
            }
            self.event(&format!("ack:{task}"));
            Ok(())
        }

        fn cleanup(&self, task: &Self::Task, _output: &()) -> Result<()> {
            let mut state = self.state.lock().unwrap();
            assert!(state.events.contains(&format!("ack:{task}")));
            state.events.push(format!("cleanup:{task}"));
            state.active -= 1;
            self.changed.notify_all();
            Ok(())
        }

        fn release(
            &self,
            task: &mut Self::Task,
            outcome: dispatch::ReleaseOutcome,
            _: &anyhow::Error,
        ) -> Result<()> {
            let outcome = match outcome {
                dispatch::ReleaseOutcome::Failed => "failed",
                dispatch::ReleaseOutcome::Retry => "retry",
            };
            self.event(&format!("release:{task}:{outcome}"));
            self.state.lock().unwrap().active -= 1;
            Ok(())
        }
    }

    #[test]
    fn distributed_pipeline_overlaps_compute_upload_and_next_prefetch_with_two_regions() {
        let operations = ScheduleOperations::new(ScheduleCase::Overlap);
        execute_work(
            &operations,
            true,
            true,
            Duration::ZERO,
            &AtomicBool::new(false),
        )
        .unwrap();
        let state = operations.state.lock().unwrap();
        assert_eq!(state.maximum, 2);
        assert_eq!(state.active, 0);
        let position = |event: &str| {
            state
                .events
                .iter()
                .position(|value| value == event)
                .unwrap()
        };
        assert!(position("compute:a") < position("prepare:b"));
        assert!(position("prepare:b") < position("computed:a"));
        assert!(position("compute:b") < position("ack:a"));
        assert!(position("cleanup:a") < position("prepare:c"));
        assert!(position("prepare:c") < position("computed:b"));
    }

    struct RecoveringWork {
        stage: &'static str,
        fatal: bool,
        failures: AtomicUsize,
        occupied: AtomicBool,
        acknowledged: AtomicBool,
        cleaned: AtomicUsize,
        releases: Mutex<Vec<&'static str>>,
    }

    impl RecoveringWork {
        fn fail_once(&self, stage: &str) -> Result<()> {
            if self.stage == stage && self.failures.fetch_add(1, Ordering::SeqCst) == 0 {
                if self.fatal {
                    bail!("Invalid response");
                }
                return Err(crate::network::Transient("TLS connection timeout".into()).into());
            }
            Ok(())
        }
    }

    impl WorkOperations for RecoveringWork {
        type Task = ();
        type Output = ();

        fn claim(&self, _: u8) -> Result<WorkClaim<()>> {
            self.fail_once("claim")?;
            if self.acknowledged.load(Ordering::SeqCst)
                || self.occupied.swap(true, Ordering::SeqCst)
            {
                return Ok(WorkClaim::Idle {
                    done: self.acknowledged.load(Ordering::SeqCst),
                    failed: 0,
                    retry: Duration::from_millis(1),
                });
            }
            Ok(WorkClaim::Task(()))
        }

        fn region<'a>(&self, _: &'a ()) -> &'a str {
            "test"
        }
        fn prepare(&self, _: &mut (), _: &Arc<PipelineFlow>, _: usize) -> Result<()> {
            self.fail_once("prepare")
        }
        fn ready(&self, _: &()) -> Result<()> {
            Ok(())
        }
        fn compute(&self, _: &mut (), flow: &Arc<PipelineFlow>, _: usize) -> Result<()> {
            if self.stage == "source-http" {
                let attempt = self.failures.fetch_add(1, Ordering::SeqCst);
                return download_response(if attempt < 16 { 404 } else { 200 }, None);
            }
            if self.stage == "replication-head" {
                let attempt = self.failures.fetch_add(1, Ordering::SeqCst);
                let anchor = source::replication_state(
                    "sequenceNumber=3990\ntimestamp=2026-10-01T00:00:00Z\n",
                )?;
                let head = source::replication_state(if attempt < 16 {
                    "sequenceNumber=3989\ntimestamp=2026-09-30T00:00:00Z\n"
                } else {
                    "sequenceNumber=3990\ntimestamp=2026-10-01T00:00:00Z\n"
                })?;
                return replication_progress(&anchor, &head);
            }
            if self.stage == "prefetch" && self.failures.fetch_add(1, Ordering::SeqCst) == 0 {
                flow.record_failure(
                    crate::network::Transient("Prefetch connection timeout".into()).into(),
                );
                flow.stop();
                return flow.check();
            }
            self.fail_once("compute")
        }
        fn publish(&self, _: &(), _: &(), _: &AtomicBool) -> Result<()> {
            self.fail_once("publish")?;
            self.acknowledged.store(true, Ordering::SeqCst);
            Ok(())
        }
        fn cleanup(&self, _: &(), _: &()) -> Result<()> {
            assert!(self.acknowledged.load(Ordering::SeqCst));
            self.cleaned.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn release(
            &self,
            _: &mut (),
            outcome: dispatch::ReleaseOutcome,
            _: &anyhow::Error,
        ) -> Result<()> {
            assert!(!self.acknowledged.load(Ordering::SeqCst));
            assert_eq!(self.cleaned.load(Ordering::SeqCst), 0);
            self.releases.lock().unwrap().push(match outcome {
                dispatch::ReleaseOutcome::Retry => "retry",
                dispatch::ReleaseOutcome::Failed => "failed",
            });
            self.occupied.store(false, Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn work_recovers_network_failures_without_cleanup_or_failed_tasks_and_rejects_fatal_errors() {
        for stage in ["claim", "prepare", "compute", "prefetch", "publish"] {
            for fatal in [false, true] {
                if fatal && stage == "prefetch" {
                    continue;
                }
                let operations = RecoveringWork {
                    stage,
                    fatal,
                    failures: AtomicUsize::new(0),
                    occupied: AtomicBool::new(false),
                    acknowledged: AtomicBool::new(false),
                    cleaned: AtomicUsize::new(0),
                    releases: Mutex::new(Vec::new()),
                };
                let result = wait_for_work(&operations, true, true, Duration::ZERO, |_| {});
                assert_eq!(result.is_err(), fatal, "{stage}");
                assert_eq!(
                    operations.cleaned.load(Ordering::SeqCst),
                    usize::from(!fatal)
                );
                let releases = operations.releases.lock().unwrap();
                assert_eq!(
                    *releases,
                    if stage == "claim" {
                        vec![]
                    } else if fatal {
                        vec!["failed"]
                    } else {
                        vec!["retry"]
                    }
                );
            }
        }
    }

    #[test]
    fn work_returns_missing_source_files_for_retry_without_restarting_the_device() {
        let operations = RecoveringWork {
            stage: "source-http",
            fatal: false,
            failures: AtomicUsize::new(0),
            occupied: AtomicBool::new(false),
            acknowledged: AtomicBool::new(false),
            cleaned: AtomicUsize::new(0),
            releases: Mutex::new(Vec::new()),
        };
        let mut delays = Vec::new();
        let result = wait_for_work(&operations, true, true, Duration::ZERO, |delay| {
            delays.push(delay.as_secs());
        });
        assert!(
            result.is_ok(),
            "work exited instead of waiting for the source: {result:?}"
        );
        assert_eq!(operations.failures.load(Ordering::SeqCst), 17);
        assert_eq!(*operations.releases.lock().unwrap(), vec!["retry"; 16]);
        assert!(delays.is_empty(), "{delays:?}");
        assert_eq!(operations.cleaned.load(Ordering::SeqCst), 1);
        assert!(operations.acknowledged.load(Ordering::SeqCst));
    }

    #[test]
    fn a_retryable_region_failure_keeps_the_other_slot_running_and_skips_its_compute_turn() {
        for case in [ScheduleCase::RetryUpload, ScheduleCase::RetryPrepare] {
            let operations = ScheduleOperations::new(case);
            execute_work(
                &operations,
                true,
                true,
                Duration::ZERO,
                &AtomicBool::new(false),
            )
            .unwrap();
            let state = operations.state.lock().unwrap();
            let failed = if case == ScheduleCase::RetryUpload {
                "a"
            } else {
                "b"
            };
            for event in [
                format!("release:{failed}:retry"),
                "ack:c".into(),
                format!("ack:{}", if failed == "a" { "b" } else { "a" }),
            ] {
                assert!(state.events.contains(&event), "{event}: {:?}", state.events);
            }
            assert!(
                !state.events.iter().any(|event| event.ends_with(":failed")),
                "{:?}",
                state.events
            );
        }
    }

    #[test]
    fn work_keeps_retrying_a_stale_replication_head_until_the_source_catches_up() {
        let operations = RecoveringWork {
            stage: "replication-head",
            fatal: false,
            failures: AtomicUsize::new(0),
            occupied: AtomicBool::new(false),
            acknowledged: AtomicBool::new(false),
            cleaned: AtomicUsize::new(0),
            releases: Mutex::new(Vec::new()),
        };
        let result = wait_for_work(&operations, true, true, Duration::ZERO, |_| {});
        assert!(
            result.is_ok(),
            "work exited instead of waiting for the source: {result:?}"
        );
        assert_eq!(operations.failures.load(Ordering::SeqCst), 17);
        assert_eq!(*operations.releases.lock().unwrap(), vec!["retry"; 16]);
        assert_eq!(operations.cleaned.load(Ordering::SeqCst), 1);
        assert!(operations.acknowledged.load(Ordering::SeqCst));
    }

    #[test]
    fn inconsistent_replication_states_remain_retryable_without_relaxing_the_sequence_checks() {
        let anchor = ReplicationState {
            sequence: 3990,
            timestamp: "2026-10-01T00:00:00Z".into(),
        };
        for (sequence, timestamp) in [
            (3989, "2026-10-01T00:00:00Z"),
            (3991, "2026-09-30T00:00:00Z"),
            (3990, "2026-10-02T00:00:00Z"),
        ] {
            let state = ReplicationState {
                sequence,
                timestamp: timestamp.into(),
            };
            let error = replication_progress(&anchor, &state).unwrap_err();
            assert!(crate::network::retryable(&error), "{error}");
            assert!(error.to_string().contains("3990"));
        }
        replication_progress(&anchor, &anchor).unwrap();
        replication_progress(
            &anchor,
            &ReplicationState {
                sequence: 3991,
                timestamp: "2026-10-02T00:00:00Z".into(),
            },
        )
        .unwrap();
    }

    #[test]
    fn distributed_pipeline_waits_for_confirmed_cleanup_before_computing_on_low_disk() {
        let operations = ScheduleOperations::new(ScheduleCase::LowDisk);
        execute_work(
            &operations,
            true,
            true,
            Duration::ZERO,
            &AtomicBool::new(false),
        )
        .unwrap();
        let state = operations.state.lock().unwrap();
        let position = |event: &str| {
            state
                .events
                .iter()
                .position(|value| value == event)
                .unwrap()
        };
        assert!(position("wait:b") < position("cleanup:a"));
        assert!(position("cleanup:a") < position("compute:b"));
        assert_eq!(state.maximum, 2);
    }

    #[test]
    fn next_claim_cannot_overtake_a_waiting_prefetch_for_the_compute_turn() {
        let operations = ScheduleOperations::new(ScheduleCase::ComputeOrder);
        execute_work(
            &operations,
            true,
            true,
            Duration::ZERO,
            &AtomicBool::new(false),
        )
        .unwrap();
        let state = operations.state.lock().unwrap();
        let position = |event: &str| {
            state
                .events
                .iter()
                .position(|value| value == event)
                .unwrap()
        };
        assert!(position("claim:c") < position("compute:b"));
        assert!(position("computed:b") < position("compute:c"));
        assert_eq!(state.maximum, 2);
    }

    #[test]
    fn distributed_pipeline_failure_retains_builds_and_stops_claiming_or_publishing_more_regions() {
        let operations = ScheduleOperations::new(ScheduleCase::UploadFailure);
        let error = execute_work(
            &operations,
            true,
            true,
            Duration::ZERO,
            &AtomicBool::new(false),
        )
        .unwrap_err();
        assert!(error.to_string().contains("Injected upload failure"));
        let state = operations.state.lock().unwrap();
        assert_eq!(state.next, 2);
        for event in [
            "computed:a",
            "computed:b",
            "release:a:failed",
            "release:b:retry",
        ] {
            assert!(
                state.events.contains(&event.into()),
                "{event}: {:?}",
                state.events
            );
        }
        assert!(
            !state
                .events
                .iter()
                .any(|event| event.starts_with("cleanup:"))
        );
        assert!(!state.events.contains(&"upload:b".into()));
    }

    #[test]
    fn background_download_cannot_hold_the_queue_before_foreground_source_is_ready() {
        let flow = Arc::new(PipelineFlow::new(true));
        flow.phase(0, WorkPhase::Preparing);
        flow.phase(1, WorkPhase::Preparing);
        let foreground = flow.control(0);
        let background = flow.control(1);
        let thread_flow = Arc::clone(&flow);
        let (queued, queued_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            background.download_turn().unwrap();
            let _download = thread_flow.download.lock().unwrap();
            queued.send(()).unwrap();
        });
        assert!(queued_rx.recv_timeout(Duration::from_millis(50)).is_err());
        foreground.consume();
        foreground.download_turn().unwrap();
        let download = flow
            .download
            .try_lock()
            .expect("Background task blocked the foreground download");
        flow.sources_ready.lock().unwrap()[0] = true;
        drop(download);
        queued_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        thread.join().unwrap();
        flow.phase(0, WorkPhase::Preparing);
        assert!(!flow.sources_ready.lock().unwrap()[0]);
    }

    #[test]
    fn foreground_download_keeps_the_disk_floor_and_cancel_wakes_background_waiters() {
        let work = work();
        let mut settings = runtime();
        settings.min_free_gib =
            fs2::available_space(work.path()).unwrap() / (1024 * 1024 * 1024) + 1;
        let flow = Arc::new(PipelineFlow::new(true));
        let control = flow.control(0);
        control.consume();
        let mut downloader = Downloader::new(&settings).unwrap();
        downloader.control = Some(control);
        let result = downloader
            .executor()
            .block_on(downloader.budget(&settings, work.path(), 1));
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Insufficient space")
        );
        let background = flow.control(1);
        let waiter = std::thread::spawn(move || background.download_turn());
        flow.stop();
        assert!(waiter.join().unwrap().is_err());
    }

    #[test]
    fn prefetch_failure_stops_other_slots_before_the_source_is_consumed() {
        let work = work();
        fs::write(work.path().join(".downloads"), b"").unwrap();
        let flow = Arc::new(PipelineFlow::new(true));
        let failed = flow.control(0);
        let other = flow.control(1);
        failed.consume();
        let prefetch = Prefetch::controlled(
            &runtime(),
            &entry("france"),
            &work.path().join("unused-catalog"),
            work.path(),
            Arc::clone(&failed),
            false,
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !flow.cancelled.load(Ordering::Acquire) && std::time::Instant::now() < deadline {
            flow.wait(Duration::from_millis(10));
        }
        assert!(flow.cancelled.load(Ordering::Acquire));
        assert!(failed.failed.load(Ordering::Acquire));
        assert!(other.cancelled.load(Ordering::Acquire));
        assert!(!other.failed.load(Ordering::Acquire));
        assert!(prefetch.consume().is_err());
        assert!(
            flow.failure
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .to_string()
                .contains("france prefetch failed")
        );
    }

    #[test]
    fn finished_batches_are_polled_every_five_minutes_and_active_batches_every_minute() {
        assert_eq!(idle_poll(true, 60), Duration::from_secs(300));
        assert_eq!(idle_poll(false, 60), Duration::from_secs(60));
        assert_eq!(idle_poll(false, 0), Duration::from_secs(1));
        assert_eq!(idle_poll(false, 600), Duration::from_secs(60));
    }

    #[test]
    fn region_selection_accepts_all_or_configured_regions_in_request_order() {
        let root = work();
        fs::create_dir_all(root.path().join("config")).unwrap();
        fs::write(
            root.path().join("config/regions.json"),
            r#"{"regions":[{"id":"a","extract":"europe/a"},{"id":"b","extract":"europe/b"}]}"#,
        )
        .unwrap();
        let select = |selection: &[&str]| {
            select_regions(
                root.path(),
                &selection
                    .iter()
                    .map(|id| (*id).to_owned())
                    .collect::<Vec<_>>(),
            )
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| entry.id)
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(select(&["all"]).unwrap(), ["a", "b"]);
        assert_eq!(select(&["b", "a", "b"]).unwrap(), ["b", "a"]);
        for invalid in [&["all", "a"][..], &["missing"], &[]] {
            assert!(select(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn invalid_commands_have_no_filesystem_or_network_effects() {
        let work = work();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut runtime = runtime();
        runtime.data_dir = work.path().join("must-not-exist");
        for (command, selection, job, cleanup) in [
            ("update", "all", None, true),
            ("init", "all", None, false),
            ("bootstrap", "all", Some(Path::new("unused")), false),
            ("unknown", "all", None, false),
            ("update", "unknown-region", None, false),
        ] {
            assert!(
                run(
                    root,
                    &runtime,
                    &Environment::default(),
                    command,
                    &[selection.to_owned()],
                    job,
                    cleanup
                )
                .is_err()
            );
            assert!(!runtime.data_dir.exists());
        }
    }

    #[test]
    fn initialization_and_updates_check_the_scratch_volume_before_io() {
        let work = work();
        let scratch = work.path().join("missing-scratch");
        let mut settings = runtime();
        settings.start_free_gib = 0;
        settings.min_free_gib = 0;
        let environment = Environment::default();
        let mut operations = Operations {
            runtime: &settings,
            environment: &environment,
            scratch: &scratch,
            downloader: Downloader::new(&settings).unwrap(),
            catalog: work.path().join("unused-catalog"),
            publisher: None,
            lease: None,
            prefetch: None,
            source: None,
        };
        disk_check(work.path(), 0).unwrap();
        let region = entry("france");
        for error in [
            operations
                .initialize(&region, work.path(), Some(work.path()), None)
                .unwrap_err(),
            operations.update(&region, work.path()).unwrap_err(),
        ] {
            assert!(
                error.to_string().contains(scratch.to_str().unwrap()),
                "{error:#}"
            );
        }
        assert!(!work.path().join(&region.id).exists());
        assert!(!work.path().join(".downloads").exists());
        assert!(operations.prefetch.is_none());
    }

    #[test]
    fn source_http_errors_remain_retryable_without_consuming_error_bodies() {
        for status in 300..600 {
            let error = download_response(status, None).unwrap_err();
            assert!(
                crate::network::retryable(&error),
                "HTTP {status}: {error:#}"
            );
            assert!(error.to_string().contains(&status.to_string()), "{error:#}");
            assert!(
                error.to_string().contains("/000/004/919.state.txt"),
                "{error:#}"
            );
        }
        let error = download_response(429, Some("172800")).unwrap_err();
        assert_eq!(
            crate::network::retry_delay(&error, Duration::from_secs(60), 0),
            Duration::from_secs(86_400)
        );
    }

    fn download_response(status: u16, retry_after: Option<&'static str>) -> Result<()> {
        use std::{io::BufRead, net::TcpListener};

        let work = work();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/000/004/919.state.txt",
            listener.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = String::new();
            let mut reader = std::io::BufReader::new(&mut stream);
            while !request.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut request).unwrap() > 0);
                assert!(request.len() <= 4096);
            }
            let header =
                retry_after.map_or_else(String::new, |value| format!("Retry-After: {value}\r\n"));
            write!(
                stream,
                "HTTP/1.1 {status} Test\r\n{header}Content-Length: 6\r\nConnection: close\r\n\r\nsource"
            )
            .unwrap();
        });
        let path = work.path().join("state.txt");
        fs::write(&path, b"retained").unwrap();
        let downloader = Downloader::new(&runtime()).unwrap();
        let result = downloader.executor().block_on(downloader.download_attempt(
            &runtime(),
            &url,
            &path,
            Duration::from_secs(2),
            Some(16_384),
        ));
        server.join().unwrap();
        assert_eq!(
            fs::read(&path).unwrap(),
            if status == 200 {
                &b"source"[..]
            } else {
                &b"retained"[..]
            }
        );
        result
    }

    #[test]
    fn download_stream_rejects_oversized_and_truncated_bodies() {
        use std::net::TcpListener;
        for (response, limit) in [
            (
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n10\r\n0123456789abcdef\r\n0\r\n\r\n",
                Some(8),
            ),
            (
                "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort",
                None,
            ),
        ] {
            let work = work();
            let server = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/source", server.local_addr().unwrap());
            let server = std::thread::spawn(move || {
                use std::io::BufRead;
                let (mut stream, _) = server.accept().unwrap();
                let mut request = String::new();
                let mut reader = std::io::BufReader::new(&mut stream);
                while !request.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut request).unwrap() > 0);
                    assert!(request.len() <= 4096);
                }
                stream.write_all(response.as_bytes()).unwrap();
            });
            let downloader = Downloader::new(&runtime()).unwrap();
            let path = work.path().join("source.part");
            let error = downloader
                .executor()
                .block_on(downloader.download_attempt(
                    &runtime(),
                    &url,
                    &path,
                    Duration::from_secs(2),
                    limit,
                ))
                .unwrap_err();
            assert_eq!(
                crate::network::retryable(&error),
                limit.is_none(),
                "{error:#}"
            );
            if let Some(limit) = limit {
                assert!(fs::metadata(path).unwrap().len() <= limit);
            }
            server.join().unwrap();
        }
    }

    fn work() -> tempfile::TempDir {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join(".build/tests");
        fs::create_dir_all(&scratch).unwrap();
        tempfile::Builder::new()
            .prefix("pipeline-")
            .tempdir_in(scratch)
            .unwrap()
    }

    fn entry(id: &str) -> Region {
        Region {
            id: id.into(),
            extract: format!("europe/{id}"),
        }
    }
    fn manifest() -> String {
        "a".repeat(64)
    }

    fn release(data: &Path, entry: &Region, manifest: &str) -> Value {
        let output = data.join(&entry.id).join("output");
        fs::create_dir_all(&output).unwrap();
        let value =
            json!({"region":entry.id,"manifest":manifest,"output":output.to_str().unwrap()});
        fs::write(
            output.join("release.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        value
    }

    fn download_job(data: &Path, entry: &Region, suffix: &str) -> PathBuf {
        let path = data
            .join(".downloads")
            .join(format!("{}-{suffix}", entry.id));
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("source.url"), entry.source_url()).unwrap();
        fs::write(path.join("source.osm.pbf"), b"fixture").unwrap();
        path
    }

    fn complete_download_job(data: &Path, entry: &Region) -> (PathBuf, Vec<u8>, Vec<u8>) {
        use md5::{Digest, Md5};
        let job = data
            .join(".downloads")
            .join(format!("{}-retained", entry.id));
        fs::create_dir_all(&job).unwrap();
        fs::write(job.join("source.url"), entry.source_url()).unwrap();
        fs::write(
            job.join("coverage.json"),
            r#"{"type":"Polygon","coordinates":[[[-1,-1],[1,-1],[1,1],[-1,1],[-1,-1]]]}"#,
        )
        .unwrap();
        let input = crate::test_common::write_pbf(
            &job,
            "source",
            r#"<osm version="0.6"><node id="1" lat="0" lon="0"><tag k="name" v="Cafe"/><tag k="amenity" v="cafe"/></node></osm>"#,
            &[
                ("osmosis_replication_timestamp", "2020-01-01T00:00:00Z"),
                ("osmosis_replication_sequence_number", "42"),
                ("osmosis_replication_base_url", &entry.updates_url()),
            ],
        );
        let bytes = fs::read(input).unwrap();
        let checksum = format!("{:x} source.osm.pbf\n", Md5::digest(&bytes)).into_bytes();
        fs::write(job.join("source.md5"), &checksum).unwrap();
        (job, bytes, checksum)
    }

    #[test]
    fn retained_snapshot_survives_repeated_anchor_404_without_duplicate_downloads() {
        let data = work();
        let entry = entry("france");
        let identity = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let (job, bytes, checksum) = complete_download_job(data.path(), &entry);
        let settings = runtime();
        let downloader = Downloader::new(&settings).unwrap();
        let mut pbf_downloads = 0;
        for attempt in 0..17 {
            let selected = retained_download(data.path(), &entry, &identity)
                .unwrap()
                .unwrap();
            assert_eq!(selected, job);
            downloader
                .snapshot_with_download(&settings, &identity, &selected, |url, path, _| {
                    if url == identity.checksum_url()? {
                        fs::write(path, &checksum)?;
                    } else {
                        pbf_downloads += 1;
                        fs::write(path, &bytes)?;
                    }
                    Ok(())
                })
                .unwrap();
            let anchor = download_response(if attempt < 16 { 404 } else { 200 }, None);
            assert_eq!(
                fs::read_dir(data.path().join(".downloads"))
                    .unwrap()
                    .count(),
                1
            );
            if let Err(error) = anchor {
                assert!(crate::network::retryable(&error));
                assert!(!data.path().join(&entry.id).exists());
                continue;
            }
            let metadata = source::stamp(
                &job.join("source.osm.pbf"),
                &job.join("source.md5"),
                &identity.replication_url,
            )
            .unwrap();
            let indexed = incremental::initialize(
                &incremental::InitOptions {
                    input: job.join("source.osm.pbf"),
                    state: data.path().join(&entry.id),
                    coverage: job.join("coverage.json"),
                    region: entry.id.clone(),
                    source_timestamp: metadata.timestamp,
                    source_sequence: metadata.sequence,
                    source_sha256: metadata.sha256,
                    replication_url: metadata.replication_url,
                },
                &settings.compute_options(),
            )
            .unwrap();
            assert_eq!(indexed["sequence"], 42);
            assert_eq!(indexed["count"], 1);
        }
        assert_eq!(pbf_downloads, 0);
        assert_eq!(fs::read(job.join("source.osm.pbf")).unwrap(), bytes);
        assert!(data.path().join(&entry.id).join("state.sqlite").is_file());
    }

    #[test]
    fn retained_snapshot_refreshes_changed_remote_bytes_and_repairs_corrupt_local_bytes() {
        use md5::{Digest, Md5};
        let data = work();
        let entry = entry("france");
        let identity = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let (job, _, _) = complete_download_job(data.path(), &entry);
        let updated = crate::test_common::write_pbf(
            data.path(),
            "updated",
            r#"<osm version="0.6"><node id="2" lat="0" lon="0"/></osm>"#,
            &[
                ("osmosis_replication_timestamp", "2020-01-02T00:00:00Z"),
                ("osmosis_replication_sequence_number", "43"),
                ("osmosis_replication_base_url", &entry.updates_url()),
            ],
        );
        let bytes = fs::read(updated).unwrap();
        let checksum = format!("{:x} source.osm.pbf\n", Md5::digest(&bytes)).into_bytes();
        let settings = runtime();
        let downloader = Downloader::new(&settings).unwrap();
        for corrupt in [false, true] {
            if corrupt {
                fs::write(job.join("source.osm.pbf"), b"corrupted").unwrap();
            }
            let mut pbf_downloads = 0;
            downloader
                .snapshot_with_download(&settings, &identity, &job, |url, path, _| {
                    if url == identity.checksum_url()? {
                        fs::write(path, &checksum)?;
                    } else {
                        pbf_downloads += 1;
                        fs::write(path, &bytes)?;
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(pbf_downloads, 1);
            assert_eq!(
                fs::read_dir(data.path().join(".downloads"))
                    .unwrap()
                    .count(),
                1
            );
            assert_eq!(
                source::stamp(
                    &job.join("source.osm.pbf"),
                    &job.join("source.md5"),
                    &identity.replication_url
                )
                .unwrap()
                .sequence,
                43
            );
        }
    }

    #[test]
    fn retained_downloads_require_matching_source_and_reject_symbolic_links() {
        let data = work();
        let entry = entry("france");
        let primary = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let alternate = SourceIdentity::from_replication_url(
            "https://download.openstreetmap.fr/replication/europe/france/minute",
        )
        .unwrap();
        let (job, _, _) = complete_download_job(data.path(), &entry);
        let candidates = data.path().join(".candidates").join(&entry.id);
        let (candidate, _, _) = complete_download_job(&candidates, &entry);
        fs::write(
            candidate.join("source.url"),
            alternate.source_url().unwrap(),
        )
        .unwrap();
        assert_eq!(
            retained_download(data.path(), &entry, &primary).unwrap(),
            Some(job.clone())
        );
        assert!(
            retained_download(data.path(), &entry, &alternate)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            retained_download(&candidates, &entry, &alternate).unwrap(),
            Some(candidate)
        );
        assert!(
            retained_download(&candidates, &entry, &primary)
                .unwrap()
                .is_none()
        );
        let retained = job.join("original.pbf");
        fs::rename(job.join("source.osm.pbf"), &retained).unwrap();
        std::os::unix::fs::symlink(&retained, job.join("source.osm.pbf")).unwrap();
        assert!(retained_download(data.path(), &entry, &primary).is_err());
        assert!(retained.is_file());
    }

    #[test]
    fn invalid_remote_snapshot_is_a_retryable_failure_after_the_inner_limit() {
        let data = work();
        let entry = entry("france");
        let identity = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let (job, _, _) = complete_download_job(data.path(), &entry);
        let mut settings = runtime();
        settings.download_retries = 1;
        settings.download_retry_delay = Duration::ZERO;
        let downloader = Downloader::new(&settings).unwrap();
        let mut pbf_downloads = 0;
        let result =
            downloader.snapshot_with_download(&settings, &identity, &job, |url, path, _| {
                if url == identity.checksum_url()? {
                    fs::write(path, b"00000000000000000000000000000000 source.osm.pbf\n")?;
                } else {
                    pbf_downloads += 1;
                    fs::write(path, b"invalid PBF")?;
                }
                Ok(())
            });
        assert!(crate::network::retryable(&result.unwrap_err()));
        assert_eq!(pbf_downloads, 2);
    }

    #[test]
    fn standalone_snapshot_retries_source_rollover_beyond_the_inner_limit() {
        let data = work();
        let entry = entry("france");
        let identity = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let (job, bytes, checksum) = complete_download_job(data.path(), &entry);
        let mut settings = runtime();
        settings.download_retries = 1;
        settings.download_retry_delay = Duration::ZERO;
        for controlled in [false, true] {
            let mut downloader = Downloader::new(&settings).unwrap();
            if controlled {
                downloader.control = Some(Arc::new(DownloadControl::default()));
            }
            let mut checksums = 0;
            let result =
                downloader.snapshot_with_download(&settings, &identity, &job, |url, path, _| {
                    if url == identity.checksum_url()? {
                        checksums += 1;
                        fs::write(
                            path,
                            if checksums <= 8 && checksums % 2 == 0 {
                                b"00000000000000000000000000000000 source.osm.pbf\n".as_slice()
                            } else {
                                checksum.as_slice()
                            },
                        )?;
                    } else {
                        fs::write(path, &bytes)?;
                    }
                    Ok(())
                });
            if controlled {
                assert!(crate::network::retryable(&result.unwrap_err()));
                assert_eq!(checksums, 4);
            } else {
                result.unwrap();
                assert_eq!(checksums, 10);
            }
        }
    }

    fn marker(data: &Path, entry: &Region, names: &[String]) -> PathBuf {
        let path = data.join(format!(".cleanup-{}.json", entry.id));
        fs::write(
            &path,
            serde_json::to_vec(&json!({"region":entry.id,"manifest":manifest(),"downloads":names}))
                .unwrap(),
        )
        .unwrap();
        path
    }

    #[test]
    fn cleanup_removes_only_confirmed_region_and_owned_downloads() {
        let work = work();
        let entry = entry("france");
        release(work.path(), &entry, &manifest());
        let own = download_job(work.path(), &entry, "ab12");
        let pending = download_job(work.path(), &super::tests::entry("germany"), "pending");
        let other = download_job(work.path(), &entry, "other");
        fs::write(
            other.join("source.url"),
            "https://download.geofabrik.de/europe/germany-latest.osm.pbf",
        )
        .unwrap();
        let builds = work.path().join(".builds");
        fs::create_dir(&builds).unwrap();
        cleanup_region(&entry, work.path(), &manifest()).unwrap();
        assert!(!work.path().join(&entry.id).exists());
        assert!(!own.exists());
        assert!(pending.exists());
        assert!(other.exists());
        assert!(builds.exists());
        assert!(!work.path().join(".cleanup-france.json").exists());
    }

    #[test]
    fn cleanup_rejects_unconfirmed_manifest_without_deleting_data() {
        let work = work();
        let entry = entry("france");
        release(work.path(), &entry, &manifest());
        let own = download_job(work.path(), &entry, "ab12");
        assert!(cleanup_region(&entry, work.path(), &"b".repeat(64)).is_err());
        assert!(work.path().join(&entry.id).exists());
        assert!(own.exists());
    }

    #[test]
    fn interrupted_cleanup_resumes_after_state_or_source_file_was_deleted() {
        let work = work();
        let entry = entry("france");
        let own = download_job(work.path(), &entry, "ab12");
        fs::remove_file(own.join("source.url")).unwrap();
        marker(
            work.path(),
            &entry,
            &["france-ab12".into(), "france-alreadygone".into()],
        );
        resume_cleanup(&entry, work.path(), &manifest()).unwrap();
        assert!(!own.exists());
    }

    #[test]
    fn resume_validates_every_target_before_deleting_any() {
        let work = work();
        let entry = entry("france");
        release(work.path(), &entry, &manifest());
        let own = download_job(work.path(), &entry, "ab12");
        let changed = download_job(work.path(), &entry, "changed");
        fs::write(changed.join("source.url"), "changed").unwrap();
        marker(
            work.path(),
            &entry,
            &["france-ab12".into(), "france-changed".into()],
        );
        assert!(resume_cleanup(&entry, work.path(), &manifest()).is_err());
        assert!(own.exists());
        assert!(work.path().join(&entry.id).exists());
    }

    #[test]
    fn resume_rejects_escape_remote_change_and_newer_local_release() {
        let work = work();
        let entry = entry("france");
        release(work.path(), &entry, &manifest());
        marker(work.path(), &entry, &["../outside".into()]);
        assert!(resume_cleanup(&entry, work.path(), &manifest()).is_err());
        marker(work.path(), &entry, &[]);
        assert!(resume_cleanup(&entry, work.path(), &"b".repeat(64)).is_err());
        release(work.path(), &entry, &"b".repeat(64));
        assert!(resume_cleanup(&entry, work.path(), &manifest()).is_err());
        assert!(work.path().join(&entry.id).exists());
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_rejects_links_to_state_downloads_and_source_files() {
        use std::os::unix::fs::symlink;
        for linked in [
            "state",
            "downloads",
            "job",
            "source",
            "marker",
            "output",
            "release",
        ] {
            let work = work();
            let entry = entry("france");
            release(work.path(), &entry, &manifest());
            let own = download_job(work.path(), &entry, "ab12");
            let target = match linked {
                "state" => work.path().join("france"),
                "downloads" => work.path().join(".downloads"),
                "job" => own,
                "source" => own.join("source.url"),
                "marker" => work.path().join(".cleanup-france.json"),
                "output" => work.path().join("france/output"),
                _ => work.path().join("france/output/release.json"),
            };
            let external = work.path().join("preserved");
            if target.exists() {
                fs::rename(&target, &external).unwrap();
            } else {
                fs::write(&external, "preserve").unwrap();
            }
            symlink(&external, &target).unwrap();
            assert!(
                cleanup_region(&entry, work.path(), &manifest()).is_err(),
                "{linked}"
            );
            assert!(external.exists(), "{linked}");
        }
    }

    #[derive(Default)]
    struct Fake {
        events: Vec<String>,
        remote: BTreeMap<String, String>,
        fail_update: Option<String>,
        fail_publish: Option<String>,
        confirm: bool,
        cleaned_before: Option<String>,
        prefetched: Option<String>,
        prefetches: Vec<String>,
        fail_prefetch: Option<String>,
        cancelled: bool,
    }

    impl RegionalOperations for Fake {
        fn initialize(
            &mut self,
            entry: &Region,
            data: &Path,
            _job: Option<&Path>,
            next: Option<&Region>,
        ) -> Result<Value> {
            if let Some(previous) = &self.cleaned_before {
                ensure!(
                    !data.join(previous).exists(),
                    "Prior region must be cleaned before next initialization"
                );
            }
            self.events.push(format!("init:{}", entry.id));
            if self.prefetched.as_deref() == Some(&entry.id) {
                self.prefetched = None;
                ensure!(
                    self.fail_prefetch.as_deref() != Some(&entry.id),
                    "Injected prefetch failure"
                );
            }
            if self.prefetched.is_none()
                && let Some(next) = next
            {
                self.prefetched = Some(next.id.clone());
                self.prefetches.push(next.id.clone());
            }
            Ok(release(data, entry, &manifest()))
        }
        fn update(&mut self, entry: &Region, data: &Path) -> Result<Value> {
            self.events.push(format!("update:{}", entry.id));
            ensure!(
                self.fail_update.as_deref() != Some(&entry.id),
                "Injected update failure"
            );
            Ok(release(data, entry, &manifest()))
        }
        fn status(&mut self, entry: &Region, data: &Path) -> Result<Value> {
            self.events.push(format!("status:{}", entry.id));
            Ok(serde_json::from_slice(&fs::read(
                data.join(&entry.id).join("output/release.json"),
            )?)?)
        }
        fn publish(&mut self, output: &Path) -> Result<()> {
            let value: Value = serde_json::from_slice(&fs::read(output.join("release.json"))?)?;
            let id = string(&value, "region")?;
            self.events.push(format!("publish:{id}"));
            ensure!(
                self.fail_publish.as_deref() != Some(id),
                "Injected publication failure"
            );
            if self.confirm {
                self.remote
                    .insert(id.into(), string(&value, "manifest")?.into());
            }
            Ok(())
        }
        fn published_regions(&mut self) -> Result<BTreeMap<String, String>> {
            Ok(self.remote.clone())
        }
        fn cancel_prefetch(&mut self) {
            self.cancelled = true;
            self.prefetched = None;
        }
        fn start_prefetch(&mut self, next: Option<&Region>, _data: &Path) {
            if self.prefetched.is_none()
                && let Some(next) = next
            {
                self.prefetched = Some(next.id.clone());
                self.prefetches.push(next.id.clone());
            }
        }
    }

    #[test]
    fn each_region_updates_and_publishes_before_next_region() {
        let work = work();
        let mut operations = Fake::default();
        execute_regions(
            &mut operations,
            &[entry("france"), entry("germany")],
            "bootstrap",
            work.path(),
            None,
            false,
        )
        .unwrap();
        assert_eq!(
            operations.events,
            [
                "init:france",
                "update:france",
                "publish:france",
                "init:germany",
                "update:germany",
                "publish:germany"
            ]
        );
        assert_eq!(operations.prefetches, ["germany"]);
    }

    #[test]
    fn normal_batch_continues_after_failure_and_never_publishes_partial_update() {
        let work = work();
        let mut operations = Fake {
            fail_update: Some("france".into()),
            ..Fake::default()
        };
        assert!(
            execute_regions(
                &mut operations,
                &[entry("france"), entry("germany")],
                "bootstrap",
                work.path(),
                None,
                false
            )
            .is_err()
        );
        assert_eq!(
            operations.events,
            [
                "init:france",
                "update:france",
                "init:germany",
                "update:germany",
                "publish:germany"
            ]
        );
    }

    #[test]
    fn cleanup_stops_on_publication_failure_and_retains_data() {
        let work = work();
        let mut operations = Fake {
            fail_publish: Some("france".into()),
            ..Fake::default()
        };
        assert!(
            execute_regions(
                &mut operations,
                &[entry("france"), entry("germany")],
                "bootstrap",
                work.path(),
                None,
                true
            )
            .is_err()
        );
        assert_eq!(
            operations.events,
            ["init:france", "update:france", "publish:france"]
        );
        assert!(work.path().join("france").exists());
        assert!(!work.path().join("germany").exists());
    }

    #[test]
    fn cleanup_waits_for_remote_confirmation() {
        let work = work();
        let mut operations = Fake::default();
        assert!(
            execute_regions(
                &mut operations,
                &[entry("france")],
                "bootstrap",
                work.path(),
                None,
                true
            )
            .is_err()
        );
        assert!(work.path().join("france").exists());
        operations.confirm = true;
        execute_regions(
            &mut operations,
            &[entry("france")],
            "bootstrap",
            work.path(),
            None,
            true,
        )
        .unwrap();
        assert!(!work.path().join("france").exists());
    }

    #[test]
    fn cleanup_completes_before_starting_next_region_and_repeat_skips_build() {
        let work = work();
        let mut operations = Fake {
            confirm: true,
            cleaned_before: Some("france".into()),
            ..Fake::default()
        };
        let entries = [entry("france"), entry("germany")];
        execute_regions(
            &mut operations,
            &entries,
            "bootstrap",
            work.path(),
            None,
            true,
        )
        .unwrap();
        assert!(!work.path().join("france").exists());
        assert!(!work.path().join("germany").exists());
        operations.events.clear();
        execute_regions(
            &mut operations,
            &entries,
            "bootstrap",
            work.path(),
            None,
            true,
        )
        .unwrap();
        assert!(operations.events.is_empty());
    }

    #[test]
    fn normal_bootstrap_cannot_bypass_interrupted_cleanup() {
        let work = work();
        let entry = entry("france");
        marker(work.path(), &entry, &[]);
        let mut operations = Fake::default();
        assert!(
            execute_regions(
                &mut operations,
                &[entry],
                "bootstrap",
                work.path(),
                None,
                false
            )
            .is_err()
        );
        assert!(operations.events.is_empty());
    }

    #[test]
    fn initial_command_builds_without_publication() {
        let work = work();
        let mut operations = Fake::default();
        execute_regions(
            &mut operations,
            &[entry("france")],
            "init",
            work.path(),
            None,
            false,
        )
        .unwrap();
        assert_eq!(operations.events, ["init:france"]);
        assert!(operations.prefetches.is_empty());
    }

    #[test]
    fn prefetch_skips_existing_and_published_regions_and_failure_belongs_to_target() {
        let work = work();
        let entries = [
            entry("france"),
            entry("existing"),
            entry("published"),
            entry("germany"),
            entry("italy"),
        ];
        release(work.path(), &entries[1], &manifest());
        let mut operations = Fake {
            confirm: true,
            remote: BTreeMap::from([("published".into(), manifest())]),
            fail_prefetch: Some("germany".into()),
            ..Fake::default()
        };
        let error = execute_regions(
            &mut operations,
            &entries,
            "bootstrap",
            work.path(),
            None,
            true,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Failed regions: germany");
        assert_eq!(operations.prefetches, ["germany"]);
        assert!(operations.events.contains(&"publish:france".into()));
        assert!(operations.events.contains(&"publish:existing".into()));
        assert!(!operations.events.contains(&"init:published".into()));
        assert!(!operations.events.contains(&"publish:germany".into()));
        assert!(!operations.events.contains(&"init:italy".into()));
        assert!(operations.cancelled);
        assert!(!work.path().join("france").exists());
    }

    #[test]
    fn normal_batch_keeps_next_download_when_current_region_fails() {
        let work = work();
        let mut operations = Fake {
            fail_update: Some("france".into()),
            ..Fake::default()
        };
        execute_regions(
            &mut operations,
            &[entry("france"), entry("germany"), entry("italy")],
            "bootstrap",
            work.path(),
            None,
            false,
        )
        .unwrap_err();
        assert_eq!(operations.prefetches, ["germany", "italy"]);
        assert!(operations.events.contains(&"publish:germany".into()));
        assert!(operations.events.contains(&"publish:italy".into()));
    }

    #[cfg(unix)]
    #[test]
    fn cleanup_failure_cancels_pending_prefetch() {
        let work = work();
        let france = entry("france");
        let job = download_job(work.path(), &france, "unsafe");
        let retained = job.join("retained.url");
        fs::rename(job.join("source.url"), &retained).unwrap();
        std::os::unix::fs::symlink(&retained, job.join("source.url")).unwrap();
        let mut operations = Fake {
            confirm: true,
            ..Fake::default()
        };
        let error = execute_regions(
            &mut operations,
            &[france, entry("germany")],
            "bootstrap",
            work.path(),
            None,
            true,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Failed regions: france");
        assert_eq!(operations.prefetches, ["germany"]);
        assert!(!operations.events.contains(&"init:germany".into()));
        assert!(operations.cancelled);
        assert!(job.exists());
    }

    #[test]
    fn prefetch_drop_cancels_joins_and_removes_only_its_unconsumed_directory() {
        let work = work();
        let owned = tempfile::Builder::new()
            .prefix("pending-")
            .tempdir_in(work.path())
            .unwrap();
        let path = owned.path().to_path_buf();
        fs::write(path.join("source.osm.pbf.part"), b"partial").unwrap();
        let preserved = work.path().join("preserved");
        fs::write(&preserved, "user data").unwrap();
        let control = Arc::new(DownloadControl::default());
        let thread_control = Arc::clone(&control);
        let (finished, receiver) = std::sync::mpsc::channel();
        let task = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(thread_control.cancelled());
            finished.send(()).unwrap();
            Ok(owned)
        });
        drop(Prefetch {
            region: "germany".into(),
            control,
            task: Some(task),
            error: None,
        });
        receiver.try_recv().unwrap();
        assert!(!path.exists());
        assert!(preserved.exists());
    }

    #[test]
    fn completed_prefetch_stays_owned_until_consumption() {
        let work = work();
        let owned = tempfile::Builder::new()
            .prefix("ready-")
            .tempdir_in(work.path())
            .unwrap();
        let path = owned.path().to_path_buf();
        let prefetch = Prefetch {
            region: "germany".into(),
            control: Arc::new(DownloadControl::default()),
            task: Some(std::thread::spawn(move || Ok(owned))),
            error: None,
        };
        let settings = runtime();
        let environment = Environment::default();
        let mut operations = Operations {
            runtime: &settings,
            environment: &environment,
            scratch: work.path(),
            downloader: Downloader::new(&settings).unwrap(),
            catalog: work.path().join("unused-catalog"),
            publisher: None,
            lease: None,
            prefetch: Some(prefetch),
            source: None,
        };
        operations.start_prefetch(Some(&entry("italy")), work.path());
        assert_eq!(operations.prefetch.as_ref().unwrap().region, "germany");
        assert_eq!(operations.prefetch.take().unwrap().consume().unwrap(), path);
        assert!(path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn existing_state_prefetches_past_an_interrupted_region() {
        let work = work();
        let entries = [entry("france"), entry("germany"), entry("italy")];
        release(work.path(), &entries[0], &manifest());
        std::os::unix::fs::symlink(
            work.path().join("absent"),
            work.path().join(".cleanup-germany.json"),
        )
        .unwrap();
        let mut operations = Fake::default();
        let error = execute_regions(
            &mut operations,
            &entries,
            "bootstrap",
            work.path(),
            None,
            false,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Failed regions: germany");
        assert_eq!(operations.prefetches, ["italy"]);
        assert!(!operations.events.contains(&"init:france".into()));
        assert!(operations.events.contains(&"publish:france".into()));
        assert!(operations.events.contains(&"publish:italy".into()));
    }

    #[test]
    fn rejected_initialization_releases_its_prefetch_slot_and_owned_files() {
        let work = work();
        let owned = tempfile::Builder::new()
            .prefix("pending-")
            .tempdir_in(work.path())
            .unwrap();
        let path = owned.path().to_path_buf();
        let mut settings = runtime();
        settings.start_free_gib =
            fs2::available_space(work.path()).unwrap() / (1024 * 1024 * 1024) + 1;
        settings.min_free_gib = 0;
        let environment = Environment::default();
        let mut operations = Operations {
            runtime: &settings,
            environment: &environment,
            scratch: work.path(),
            downloader: Downloader::new(&settings).unwrap(),
            catalog: work.path().join("unused-catalog"),
            publisher: None,
            lease: None,
            prefetch: Some(Prefetch {
                region: "germany".into(),
                control: Arc::new(DownloadControl::default()),
                task: Some(std::thread::spawn(move || Ok(owned))),
                error: None,
            }),
            source: None,
        };
        let error = operations
            .initialize(&entry("germany"), work.path(), None, None)
            .unwrap_err();
        assert!(error.to_string().contains("GiB free"));
        assert!(operations.prefetch.is_none());
        assert!(!path.exists());
    }

    #[test]
    fn cancelled_download_interrupts_stalled_headers_and_body() {
        use std::net::TcpListener;
        for headers in [false, true] {
            let work = work();
            let server = TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/source", server.local_addr().unwrap());
            let (ready, ready_rx) = std::sync::mpsc::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let server = std::thread::spawn(move || {
                use std::io::Read;
                let (mut stream, _) = server.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut request = [0_u8; 4096];
                assert!(stream.read(&mut request).unwrap() > 0);
                if headers {
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nx",
                        )
                        .unwrap();
                }
                ready.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            });
            let control = Arc::new(DownloadControl::default());
            let thread_control = Arc::clone(&control);
            let path = work.path().join("source.part");
            let observed_path = path.clone();
            let (finished, finished_rx) = std::sync::mpsc::channel();
            let task = std::thread::spawn(move || {
                let mut runtime = runtime();
                runtime.start_free_gib = 0;
                runtime.min_free_gib = 0;
                let mut downloader = Downloader::new(&runtime).unwrap();
                downloader.control = Some(thread_control);
                let result = downloader.executor().block_on(downloader.download_attempt(
                    &runtime,
                    &url,
                    &path,
                    Duration::from_secs(60),
                    None,
                ));
                drop(downloader);
                finished.send(result).unwrap();
            });
            ready_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            if headers {
                let until = std::time::Instant::now() + Duration::from_secs(2);
                while fs::metadata(&observed_path).map_or(0, |metadata| metadata.len()) != 1
                    && std::time::Instant::now() < until
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert_eq!(fs::metadata(&observed_path).unwrap().len(), 1);
            }
            control.cancel();
            let result = finished_rx.recv_timeout(Duration::from_secs(1));
            release.send(()).unwrap();
            server.join().unwrap();
            task.join().unwrap();
            assert!(
                result
                    .unwrap()
                    .unwrap_err()
                    .to_string()
                    .contains("cancelled")
            );
        }
    }

    #[test]
    fn disk_pause_resumes_the_same_response_without_consuming_network_timeout() {
        use std::net::TcpListener;
        let work = work();
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/source", server.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            use std::io::Read;
            let (mut stream, _) = server.accept().unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).unwrap() > 0);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\ncontent",
                )
                .unwrap();
        });
        let control = Arc::new(DownloadControl::default());
        let thread_control = Arc::clone(&control);
        let path = work.path().join("source.part");
        let thread_path = path.clone();
        let mut settings = runtime();
        settings.start_free_gib =
            fs2::available_space(work.path()).unwrap() / (1024 * 1024 * 1024) + 1;
        let (finished, finished_rx) = std::sync::mpsc::channel();
        let task = std::thread::spawn(move || {
            let mut downloader = Downloader::new(&settings).unwrap();
            downloader.control = Some(thread_control);
            let result = downloader.executor().block_on(downloader.download_attempt(
                &settings,
                &url,
                &thread_path,
                Duration::from_millis(500),
                None,
            ));
            finished.send(result).unwrap();
        });
        let until = std::time::Instant::now() + Duration::from_secs(3);
        while !path.exists() && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(path.exists());
        assert!(
            finished_rx
                .recv_timeout(Duration::from_millis(600))
                .is_err()
        );
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        control.consume();
        finished_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"content");
        task.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn a_paused_prefetch_yields_the_download_queue_to_a_waiting_foreground_download() {
        use std::net::TcpListener;
        let work = work();
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/source", server.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            use std::io::Read;
            let (mut stream, _) = server.accept().unwrap();
            let mut request = [0_u8; 4096];
            assert!(stream.read(&mut request).unwrap() > 0);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\ncontent",
                )
                .unwrap();
        });
        let mut settings = runtime();
        settings.start_free_gib =
            fs2::available_space(work.path()).unwrap() / (1024 * 1024 * 1024) + 1;
        let flow = Arc::new(PipelineFlow::new(true));
        let background = flow.control(1);
        let path = work.path().join("source.part");
        let thread_flow = Arc::clone(&flow);
        let thread_path = path.clone();
        let prefetch = std::thread::spawn(move || {
            let _download = thread_flow.download.lock().unwrap();
            let mut downloader = Downloader::new(&settings).unwrap();
            downloader.control = Some(background);
            downloader.executor().block_on(downloader.download_attempt(
                &settings,
                &url,
                &thread_path,
                Duration::from_secs(5),
                None,
            ))
        });
        let until = std::time::Instant::now() + Duration::from_secs(3);
        while !path.exists() && std::time::Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(path.exists());
        let (acquired, acquired_rx) = std::sync::mpsc::channel();
        let waiter_flow = Arc::clone(&flow);
        let waiter = std::thread::spawn(move || {
            let _download = waiter_flow.foreground_download();
            acquired.send(()).unwrap();
        });
        acquired_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("A paused prefetch kept the download queue from the foreground");
        let error = prefetch.join().unwrap().unwrap_err();
        assert!(error.downcast_ref::<Yielded>().is_some(), "{error:#}");
        assert!(!flow.cancelled.load(Ordering::Acquire));
        waiter.join().unwrap();
        server.join().unwrap();
    }

    #[test]
    fn interrupted_work_directories_are_removed_but_complete_downloads_are_kept() {
        let work = work();
        let data = work.path().join("data");
        let scratch = work.path().join("scratch");
        let complete = data.join(".downloads/au-nsw-complete");
        for directory in [
            data.join("init-a1"),
            data.join("replication-b2"),
            data.join("au-nsw"),
            scratch.join("catalog-c3"),
            scratch.join("other"),
            data.join(".downloads/au-nsw-partial"),
            complete.clone(),
        ] {
            fs::create_dir_all(directory).unwrap();
        }
        fs::write(
            data.join(".downloads/au-nsw-partial/source.osm.pbf.part"),
            b"x",
        )
        .unwrap();
        for name in [
            "source.url",
            "source.osm.pbf",
            "source.md5",
            "coverage.json",
        ] {
            fs::write(complete.join(name), b"x").unwrap();
        }
        sweep_interrupted(&data, &scratch).unwrap();
        for (path, kept) in [
            (data.join("init-a1"), false),
            (data.join("replication-b2"), false),
            (scratch.join("catalog-c3"), false),
            (data.join(".downloads/au-nsw-partial"), false),
            (data.join("au-nsw"), true),
            (scratch.join("other"), true),
            (complete, true),
        ] {
            assert_eq!(path.exists(), kept, "{}", path.display());
        }
    }

    #[test]
    fn downloader_drop_does_not_wait_for_a_system_resolver_task() {
        let downloader = Downloader::new(&runtime()).unwrap();
        let (started, started_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let (finished, finished_rx) = std::sync::mpsc::channel();
        downloader.executor().spawn_blocking(move || {
            started.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            finished.send(()).unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let before = std::time::Instant::now();
        drop(downloader);
        let elapsed = before.elapsed();
        release.send(()).unwrap();
        finished_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(elapsed < Duration::from_millis(500));
    }

    fn candidate_index(state: &Path, entry: &Region, identity: &SourceIdentity) -> Value {
        fs::create_dir_all(state.parent().unwrap()).unwrap();
        let fixture = tempfile::Builder::new()
            .prefix("source-fixture-")
            .tempdir_in(state.parent().unwrap())
            .unwrap();
        let input = crate::test_common::write_pbf(
            fixture.path(),
            "input",
            r#"<osm version="0.6"><node id="1" lat="0" lon="0"><tag k="name" v="Cafe"/><tag k="amenity" v="cafe"/></node></osm>"#,
            &[],
        );
        let coverage = fixture.path().join("coverage.json");
        fs::write(
            &coverage,
            r#"{"type":"Polygon","coordinates":[[[-1,-1],[1,-1],[1,1],[-1,1],[-1,-1]]]}"#,
        )
        .unwrap();
        incremental::initialize(
            &incremental::InitOptions {
                source_sha256: format::hash_bytes(&fs::read(&input).unwrap()),
                input,
                state: state.to_owned(),
                coverage,
                region: entry.id.clone(),
                source_timestamp: "2020-01-01T00:00:00Z".into(),
                source_sequence: 10,
                replication_url: identity.replication_url.clone(),
            },
            &runtime().compute_options(),
        )
        .unwrap()
    }

    #[test]
    fn candidate_source_rotation_preserves_both_indexes_and_the_active_database() {
        let data = work();
        let entry = entry("france");
        let primary = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let alternate = SourceIdentity::from_replication_url(
            "https://download.openstreetmap.fr/replication/europe/france/minute",
        )
        .unwrap();
        let active = data.path().join(&entry.id);
        candidate_index(&active, &entry, &primary);
        let active_bytes = fs::read(active.join("state.sqlite")).unwrap();
        let work = data.path().join(".candidates").join(&entry.id);
        let selected = work.join(&entry.id);
        candidate_index(&selected, &entry, &primary);
        let primary_bytes = fs::read(selected.join("state.sqlite")).unwrap();
        select_candidate(&work, &entry, &alternate).unwrap();
        assert!(!selected.exists());
        assert_eq!(
            fs::read(work.join("pending-geofabrik/state.sqlite")).unwrap(),
            primary_bytes
        );
        candidate_index(&selected, &entry, &alternate);
        let alternate_bytes = fs::read(selected.join("state.sqlite")).unwrap();
        select_candidate(&work, &entry, &primary).unwrap();
        assert_eq!(incremental::source_identity(&selected).unwrap(), primary);
        assert_eq!(
            fs::read(selected.join("state.sqlite")).unwrap(),
            primary_bytes
        );
        assert_eq!(
            fs::read(work.join("pending-osm-fr/state.sqlite")).unwrap(),
            alternate_bytes
        );
        select_candidate(&work, &entry, &alternate).unwrap();
        assert_eq!(incremental::source_identity(&selected).unwrap(), alternate);
        assert_eq!(
            fs::read(selected.join("state.sqlite")).unwrap(),
            alternate_bytes
        );
        assert_eq!(
            fs::read(work.join("pending-geofabrik/state.sqlite")).unwrap(),
            primary_bytes
        );
        assert_eq!(fs::read(active.join("state.sqlite")).unwrap(), active_bytes);
    }

    #[test]
    fn candidate_finish_requires_confirmation_and_preserves_unapproved_downloads() {
        let data = work();
        let entry = entry("france");
        release(data.path(), &entry, &manifest());
        let primary = SourceIdentity::from_replication_url(&entry.updates_url()).unwrap();
        let alternate = SourceIdentity::from_replication_url(
            "https://download.openstreetmap.fr/replication/europe/france/minute",
        )
        .unwrap();
        let sources = [
            primary.source_url().unwrap(),
            alternate.source_url().unwrap(),
        ];
        let work = data.path().join(".candidates").join(&entry.id);
        let retained = work.join("pending-geofabrik");
        candidate_index(&retained, &entry, &primary);
        let primary_job = download_job(&work, &entry, "primary");
        let alternate_job = download_job(&work, &entry, "alternate");
        fs::write(alternate_job.join("source.url"), &sources[1]).unwrap();
        let other_source = download_job(&work, &entry, "unapproved");
        fs::write(
            other_source.join("source.url"),
            "https://download.openstreetmap.fr/extracts/europe/germany.osm.pbf",
        )
        .unwrap();
        let other_region = download_job(&work, &super::tests::entry("germany"), "owned");
        let unmanaged = work.join(".downloads/manual");
        fs::create_dir(&unmanaged).unwrap();
        fs::write(unmanaged.join("source.url"), &sources[1]).unwrap();
        assert!(finish_candidate(data.path(), &entry, &"b".repeat(64), &sources).is_err());
        for path in [
            &retained,
            &primary_job,
            &alternate_job,
            &other_source,
            &other_region,
            &unmanaged,
        ] {
            assert!(path.exists(), "{}", path.display());
        }
        finish_candidate(data.path(), &entry, &manifest(), &sources).unwrap();
        for path in [&retained, &primary_job, &alternate_job] {
            assert!(!path.exists(), "{}", path.display());
        }
        for path in [&other_source, &other_region, &unmanaged] {
            assert!(path.exists(), "{}", path.display());
        }
        assert!(
            data.path()
                .join(&entry.id)
                .join("output/release.json")
                .exists()
        );
    }

    #[test]
    fn source_aware_cleanup_removes_only_approved_osm_france_downloads() {
        let data = work();
        let entry = entry("france");
        release(data.path(), &entry, &manifest());
        let source = "https://download.openstreetmap.fr/extracts/europe/france.osm.pbf".to_owned();
        let alternate = download_job(data.path(), &entry, "alternate");
        fs::write(alternate.join("source.url"), &source).unwrap();
        let primary = download_job(data.path(), &entry, "primary");
        cleanup_region_sources(&entry, data.path(), &manifest(), &[source]).unwrap();
        assert!(!data.path().join(&entry.id).exists());
        assert!(!alternate.exists());
        assert!(primary.exists());
        assert!(!data.path().join(".cleanup-france.json").exists());
    }

    #[test]
    fn interrupted_osm_france_cleanup_resumes_after_the_index_has_been_removed() {
        let data = work();
        let entry = entry("france");
        let source = "https://download.openstreetmap.fr/extracts/europe/france.osm.pbf";
        let alternate = download_job(data.path(), &entry, "alternate");
        fs::write(alternate.join("source.url"), source).unwrap();
        let other = download_job(data.path(), &entry, "primary");
        let marker = data.path().join(".cleanup-france.json");
        fs::write(
            &marker,
            serde_json::to_vec(&json!({
                "region":entry.id,
                "manifest":manifest(),
                "downloads":["france-alternate","france-alreadygone"],
                "sources":[source],
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(resume_cleanup(&entry, data.path(), &"b".repeat(64)).is_err());
        assert!(alternate.exists());
        assert!(marker.exists());
        resume_cleanup(&entry, data.path(), &manifest()).unwrap();
        assert!(!alternate.exists());
        assert!(!marker.exists());
        assert!(other.exists());
    }

    #[test]
    fn retry_after_accepts_seconds_and_http_dates_but_rejects_invalid_or_past_values() {
        assert_eq!(retry_after("120"), Some(Duration::from_secs(120)));
        assert_eq!(retry_after("0"), Some(Duration::ZERO));
        assert!(retry_after("01 Jan 9999 00:00:00 GMT").is_some());
        for value in ["invalid", "-1", "1.5", "Thu, 01 Jan 1970 00:00:00 GMT"] {
            assert!(retry_after(value).is_none(), "{value}");
        }
    }

    #[test]
    fn fallback_prefetch_failure_keeps_the_pipeline_and_peer_download_paused() {
        let work = work();
        let catalog = work.path().join("catalog.json");
        fs::write(&catalog, b"{}").unwrap();
        let flow = Arc::new(PipelineFlow::new(true));
        let control = flow.control(0);
        control.consume();
        let prefetch = Prefetch::controlled(
            &runtime(),
            &entry("france"),
            &catalog,
            work.path(),
            Arc::clone(&control),
            true,
        );
        assert!(prefetch.consume().is_err());
        assert!(flow.check().is_ok());
        assert!(!flow.sources_ready.lock().unwrap()[0]);
        assert!(!control.failed.load(Ordering::Acquire));
    }

    #[test]
    fn graceful_drain_finishes_claimed_work_and_wakes_idle_slots_without_claiming_more() {
        let operations = ScheduleOperations::new(ScheduleCase::Overlap);
        let stopping = Arc::new(AtomicBool::new(false));
        let stop_handle = Arc::clone(&stopping);
        std::thread::scope(|scope| {
            let ops = &operations;
            execute_work_with_stopping(
                ops,
                false,
                true,
                Duration::from_secs(60),
                &AtomicBool::new(false),
                stopping,
                |flow| {
                    let flow = Arc::clone(flow);
                    scope.spawn(move || {
                        ops.wait_for("claim:b");
                        stop_handle.store(true, Ordering::Release);
                        flow.drain();
                    });
                },
            )
            .unwrap();
        });
        let state = operations.state.lock().unwrap();
        assert_eq!(state.active, 0);
        assert_eq!(state.next, 2);
        assert!(state.events.contains(&"cleanup:a".into()));
        assert!(state.events.contains(&"cleanup:b".into()));
        assert!(!state.events.contains(&"claim:c".into()));
    }

    #[test]
    fn shutdown_requested_without_an_active_flow_prevents_the_next_claim() {
        let operations = ScheduleOperations::new(ScheduleCase::Overlap);
        let shutdown = Shutdown {
            stopping: Arc::new(AtomicBool::new(false)),
            flow: Mutex::new(Weak::new()),
        };
        shutdown.drain();
        wait_for_work_with_stopping(
            &operations,
            false,
            true,
            Duration::from_secs(60),
            Arc::clone(&shutdown.stopping),
            |_, _| {},
            |flow| shutdown.attach(flow),
        )
        .unwrap();
        assert_eq!(operations.state.lock().unwrap().next, 0);
    }

    #[test]
    fn graceful_drain_stops_idle_daemon_immediately() {
        let operations = ScheduleOperations::new(ScheduleCase::Overlap);
        operations.state.lock().unwrap().next = 3;
        let stopping = Arc::new(AtomicBool::new(false));
        let started = std::time::Instant::now();
        execute_work_with_stopping(
            &operations,
            false,
            true,
            Duration::from_secs(60),
            &AtomicBool::new(false),
            stopping,
            |flow| {
                let flow = Arc::clone(flow);
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(20));
                    flow.drain();
                });
            },
        )
        .unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn sync_regions_fetches_authenticated_user_countries_and_updates_regions_config() {
        use std::net::TcpListener;

        let work = work();
        let config_dir = work.path().join("config");
        fs::create_dir_all(&config_dir).unwrap();
        let initial = vec![
            Region {
                id: "cn-hong-kong".into(),
                extract: "asia/china/hong-kong".into(),
            },
            Region {
                id: "cn-jiangsu".into(),
                extract: "asia/china/jiangsu".into(),
            },
            Region {
                id: "jp".into(),
                extract: "asia/japan".into(),
            },
        ];
        source::write_regions(&config_dir.join("regions.json"), &initial).unwrap();

        let catalog = work.path().join("catalog.json");
        fs::write(
            &catalog,
            serde_json::to_vec(&json!({
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {
                            "id": "japan",
                            "iso3166-1:alpha2": ["JP"],
                            "urls": { "pbf": "https://download.geofabrik.de/asia/japan/japan-latest.osm.pbf" }
                        }
                    },
                    {
                        "type": "Feature",
                        "properties": {
                            "id": "china",
                            "iso3166-1:alpha2": ["CN"],
                            "urls": { "pbf": "https://download.geofabrik.de/asia/china/china-latest.osm.pbf" }
                        }
                    },
                    {
                        "type": "Feature",
                        "properties": {
                            "id": "kazakhstan",
                            "iso3166-1:alpha2": ["KZ"],
                            "urls": { "pbf": "https://download.geofabrik.de/asia/kazakhstan/kazakhstan-latest.osm.pbf" }
                        }
                    },
                    {
                        "type": "Feature",
                        "properties": {
                            "id": "peru",
                            "iso3166-1:alpha2": ["PE"],
                            "urls": { "pbf": "https://download.geofabrik.de/south-america/peru/peru-latest.osm.pbf" }
                        }
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 2048];
            let count = stream.read(&mut request).unwrap();
            let text = String::from_utf8_lossy(&request[..count]);
            assert!(text.starts_with("GET /api/user_countries HTTP/1.1\r\n"));
            assert!(
                text.to_ascii_lowercase()
                    .contains("authorization: bearer 0123456789abcdef0123456789abcdef\r\n")
            );
            let body = serde_json::to_vec(&json!({
                "countries": [
                    { "country": "CN", "users": 50 },
                    { "country": "RU", "users": 10 },
                    { "country": "HK", "users": 8 },
                    { "country": "JP", "users": 20 },
                    { "country": "KZ", "users": 3 },
                    { "country": "PE", "users": 1 }
                ]
            }))
            .unwrap();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(&body).unwrap();
        });

        let environment = Environment::from_values(BTreeMap::from([
            (
                "OSM_PUBLISH_TOKEN".into(),
                "0123456789abcdef0123456789abcdef".into(),
            ),
            (
                "OSM_USER_COUNTRIES_URL".into(),
                format!("http://{addr}/api/user_countries"),
            ),
        ]));
        let added = missing_user_regions_with_catalog(
            work.path(),
            &runtime(),
            &environment,
            Some(&catalog),
        )
        .unwrap();
        record_regions(work.path(), &added).unwrap();
        server.join().unwrap();

        assert_eq!(
            added,
            vec![Region {
                id: "kz".into(),
                extract: "asia/kazakhstan".into(),
            }]
        );
        let updated = source::regions(&config_dir.join("regions.json")).unwrap();
        assert_eq!(
            updated,
            vec![
                Region {
                    id: "cn-hong-kong".into(),
                    extract: "asia/china/hong-kong".into(),
                },
                Region {
                    id: "cn-jiangsu".into(),
                    extract: "asia/china/jiangsu".into(),
                },
                Region {
                    id: "jp".into(),
                    extract: "asia/japan".into(),
                },
                Region {
                    id: "kz".into(),
                    extract: "asia/kazakhstan".into(),
                },
            ]
        );
    }
}
