//! Bounded WebHDFS scans and publication of new files through a selected gateway.
//! SIMPLE user.name is a claimed identity. The gateway supplies authentication.
use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    StatusCode, Url,
    blocking::{Body, Client, Response},
    redirect::Policy,
};
use serde::Deserialize;
use std::time::Duration;
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom},
};

const MAX_METADATA: u64 = 4 * 1024 * 1024;
const MAX_FILE: u64 = 256 * 1024 * 1024;
const MAX_ENTRIES: usize = 10_000;

#[derive(Deserialize)]
struct Status {
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "pathSuffix", default)]
    suffix: String,
    #[serde(default)]
    length: u64,
}

#[derive(Deserialize)]
struct StatResponse {
    #[serde(rename = "FileStatus")]
    status: Status,
}

#[derive(Deserialize)]
struct Listing {
    #[serde(rename = "FileStatus")]
    statuses: Vec<Status>,
}

#[derive(Deserialize)]
struct ListResponse {
    #[serde(rename = "FileStatuses")]
    listing: Listing,
}

#[derive(Deserialize)]
struct BooleanResponse {
    boolean: bool,
}

struct Gateway {
    client: Client,
    origin: Url,
    user: String,
}

impl Gateway {
    fn url(&self, path: &[String], operation: &str) -> Result<Url> {
        let mut url = self.origin.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| anyhow::anyhow!("invalid gateway URL"))?;
            segments.clear().push("webhdfs").push("v1");
            for segment in path {
                segments.push(segment);
            }
        }
        url.query_pairs_mut()
            .append_pair("op", operation)
            .append_pair("user.name", &self.user);
        Ok(url)
    }

    fn metadata<T: serde::de::DeserializeOwned>(
        &self,
        path: &[String],
        operation: &str,
    ) -> Result<T> {
        let response = self
            .client
            .get(self.url(path, operation)?)
            .send()?
            .error_for_status()?;
        Self::decode(response)
    }

    fn decode<T: serde::de::DeserializeOwned>(response: Response) -> Result<T> {
        ensure!(
            response.status() == StatusCode::OK,
            "WebHDFS metadata must return HTTP 200"
        );
        if let Some(size) = response.content_length() {
            ensure!(size <= MAX_METADATA, "WebHDFS metadata exceeds 4 MiB");
        }
        let mut bytes = Vec::new();
        response.take(MAX_METADATA + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 <= MAX_METADATA,
            "WebHDFS metadata exceeds 4 MiB"
        );
        serde_json::from_slice(&bytes).context("invalid WebHDFS metadata")
    }

    fn redirected(&self, request_url: &Url, response: &Response) -> Result<Url> {
        ensure!(
            response.status() == StatusCode::TEMPORARY_REDIRECT,
            "WebHDFS request must return HTTP 307, received {}",
            response.status()
        );
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .context("WebHDFS redirect missing Location")?
            .to_str()?;
        let redirect = request_url.join(location)?;
        ensure!(
            redirect.origin() == self.origin.origin(),
            "WebHDFS redirect must stay on the configured gateway origin"
        );
        ensure!(
            redirect.username().is_empty()
                && redirect.password().is_none()
                && redirect.fragment().is_none(),
            "invalid WebHDFS redirect credentials or fragment"
        );
        ensure!(
            redirect.path().starts_with("/webhdfs/"),
            "WebHDFS redirect must target the gateway API"
        );
        Ok(redirect)
    }

    fn open(
        &self,
        path: &[String],
        visit: &mut impl FnMut(&mut dyn BufRead) -> Result<bool>,
    ) -> Result<bool> {
        let request_url = self.url(path, "OPEN")?;
        let response = self.client.get(request_url.clone()).send()?;
        let redirect = self.redirected(&request_url, &response)?;
        let response = self.client.get(redirect).send()?.error_for_status()?;
        ensure!(
            response.status() == StatusCode::OK,
            "WebHDFS data response must return HTTP 200, received {}",
            response.status()
        );
        if let Some(size) = response.content_length() {
            ensure!(size <= MAX_FILE, "WebHDFS file exceeds 256 MiB");
        }
        let mut reader = BufReader::new(LimitedRead {
            inner: response,
            remaining: MAX_FILE,
        });
        visit(&mut reader)
    }
}

/// Scan one file or all visible regular files in a directory in name order.
/// The visitor receives each file as a stream and may return false to stop.
/// Visible subdirectories and symlinks are rejected. Requests have a 30 second
/// timeout. Redirects must stay on the configured gateway origin.
pub fn scan(
    location: &str,
    user: &str,
    mut visit: impl FnMut(&mut dyn BufRead) -> Result<bool>,
) -> Result<()> {
    let (gateway, path) = connect(location, user)?;
    let status: StatResponse = gateway.metadata(&path, "GETFILESTATUS")?;
    match status.status.kind.as_str() {
        "FILE" => {
            gateway.open(&path, &mut visit)?;
        }
        "DIRECTORY" => {
            let mut list: ListResponse = gateway.metadata(&path, "LISTSTATUS")?;
            ensure!(
                list.listing.statuses.len() <= MAX_ENTRIES,
                "WebHDFS directory exceeds 10,000 entries"
            );
            list.listing
                .statuses
                .sort_by(|a, b| a.suffix.cmp(&b.suffix));
            for status in list.listing.statuses {
                validate_segment(&status.suffix)?;
                if status.suffix.starts_with(['.', '_']) {
                    continue;
                }
                ensure!(
                    status.kind == "FILE",
                    "WebHDFS table directory contains a visible non-file entry"
                );
                ensure!(status.length <= MAX_FILE, "WebHDFS file exceeds 256 MiB");
                let mut child = path.clone();
                child.push(status.suffix);
                if !gateway.open(&child, &mut visit)? {
                    break;
                }
            }
        }
        other => bail!("unsupported WebHDFS entry type {other}"),
    }
    Ok(())
}

fn connect(location: &str, user: &str) -> Result<(Gateway, Vec<String>)> {
    ensure!(
        !user.is_empty() && user.len() <= 256 && !user.chars().any(char::is_control),
        "invalid WebHDFS user"
    );
    let (origin, path) = parse_location(location)?;
    Ok((
        Gateway {
            client: Client::builder()
                .redirect(Policy::none())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(30))
                .build()?,
            origin,
            user: user.to_owned(),
        },
        path,
    ))
}

/// Append one file to an existing directory without replacing existing files.
/// Upload to an exclusive random hidden name, then publish by RENAME. Only a
/// successful CREATE response authorizes removal of the hidden file on failure.
/// A lost mutation response can leave an unconfirmed hidden or published file.
pub fn append_file(location: &str, user: &str, mut file: File) -> Result<()> {
    let size = file.metadata()?.len();
    ensure!(
        file.metadata()?.is_file(),
        "WebHDFS append requires a regular file"
    );
    ensure!(size <= MAX_FILE, "WebHDFS file exceeds 256 MiB");
    file.seek(SeekFrom::Start(0))?;
    let (gateway, directory) = connect(location, user)?;
    let status: StatResponse = gateway.metadata(&directory, "GETFILESTATUS")?;
    ensure!(
        status.status.kind == "DIRECTORY",
        "WebHDFS append LOCATION must be an existing directory"
    );
    let mut random = [0_u8; 24];
    getrandom::fill(&mut random)
        .map_err(|error| anyhow::anyhow!("cannot generate WebHDFS file identity: {error}"))?;
    let id = random
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let mut staging = directory.clone();
    staging.push(format!(".hive-{id}.staging"));
    let mut destination = directory;
    destination.push(format!("part-{id}"));
    let mut create = gateway.url(&staging, "CREATE")?;
    create.query_pairs_mut().append_pair("overwrite", "false");
    let response = gateway
        .client
        .put(create.clone())
        .send()?
        .error_for_status()?;
    let redirected = gateway.redirected(&create, &response)?;
    ensure!(
        redirected.path() == create.path(),
        "WebHDFS CREATE redirect changed the staging path"
    );
    for (key, expected) in create.query_pairs() {
        let actual = redirected
            .query_pairs()
            .filter(|(name, _)| name == &key)
            .map(|(_, value)| value.into_owned())
            .collect::<Vec<_>>();
        ensure!(
            actual == [expected.as_ref()],
            "WebHDFS CREATE redirect changed {key}"
        );
    }
    let response = gateway
        .client
        .put(redirected)
        .body(Body::sized(file.take(size), size))
        .send()?
        .error_for_status()?;
    ensure!(
        response.status() == StatusCode::CREATED,
        "WebHDFS CREATE must return HTTP 201, received {}",
        response.status()
    );

    let publish = (|| -> Result<()> {
        let mut rename = gateway.url(&staging, "RENAME")?;
        rename
            .query_pairs_mut()
            .append_pair("destination", &format!("/{}", destination.join("/")));
        let response = gateway.client.put(rename).send()?.error_for_status()?;
        let result: BooleanResponse = Gateway::decode(response)?;
        ensure!(
            result.boolean,
            "WebHDFS rename did not publish the new file"
        );
        Ok(())
    })();
    if let Err(error) = publish {
        let cleanup = (|| -> Result<()> {
            let mut delete = gateway.url(&staging, "DELETE")?;
            delete.query_pairs_mut().append_pair("recursive", "false");
            let response = gateway.client.delete(delete).send()?.error_for_status()?;
            let _: BooleanResponse = Gateway::decode(response)?;
            Ok(())
        })();
        return Err(match cleanup {
            Ok(()) => error,
            Err(cleanup) => error.context(format!(
                "could not remove owned WebHDFS staging file: {cleanup:#}"
            )),
        });
    }
    Ok(())
}

fn validate_segment(segment: &str) -> Result<()> {
    ensure!(
        !segment.is_empty()
            && segment != "."
            && segment != ".."
            && !segment.contains(['/', '\\'])
            && !segment.chars().any(char::is_control),
        "invalid WebHDFS path segment"
    );
    Ok(())
}

fn parse_location(location: &str) -> Result<(Url, Vec<String>)> {
    ensure!(
        location.len() <= 8192,
        "WebHDFS location exceeds 8192 bytes"
    );
    let rest = location
        .strip_prefix("webhdfs://")
        .context("expected webhdfs:// gateway location")?;
    ensure!(
        !rest.contains(['?', '#', '\\']),
        "WebHDFS location cannot contain query, fragment or backslash"
    );
    let (authority, raw_path) = rest.split_once('/').unwrap_or((rest, ""));
    ensure!(
        !authority.contains('@'),
        "WebHDFS location cannot contain credentials"
    );
    let origin = Url::parse(&format!("http://{authority}/"))?;
    ensure!(
        origin.host_str().is_some() && !authority.is_empty(),
        "WebHDFS gateway host is required"
    );
    let mut path = Vec::new();
    for segment in raw_path.split('/').filter(|segment| !segment.is_empty()) {
        let decoded = percent_encoding::percent_decode_str(segment).decode_utf8()?;
        validate_segment(&decoded)?;
        path.push(decoded.into_owned());
    }
    Ok((origin, path))
}

struct LimitedRead<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for LimitedRead<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            let mut probe = [0];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(io::Error::other("WebHDFS file exceeds 256 MiB")),
            };
        }
        let size = output.len().min(self.remaining as usize);
        let count = self.inner.read(&mut output[..size])?;
        self.remaining -= count as u64;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpListener;
    use std::thread;

    fn append_server(upload_status: u16, rename_ok: bool) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let location = format!("webhdfs://{}/data", listener.local_addr().unwrap());
        let worker = thread::spawn(move || {
            let mut staged_path = String::new();
            let requests = if upload_status != 201 {
                3
            } else if rename_ok {
                4
            } else {
                5
            };
            for step in 0..requests {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let parts = first.split_whitespace().collect::<Vec<_>>();
                let method = parts[0];
                let url = Url::parse(&format!("{origin}{}", parts[1])).unwrap();
                let mut length = 0_usize;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = line.split_once(':') {
                        if key.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap();
                        }
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let (status, extra, body) = match step {
                    0 => {
                        assert_eq!(method, "GET");
                        assert!(url.query().unwrap().contains("op=GETFILESTATUS"));
                        (200, String::new(), r#"{"FileStatus":{"type":"DIRECTORY"}}"#)
                    }
                    1 => {
                        assert_eq!(method, "PUT");
                        assert!(body.is_empty());
                        assert!(url.query().unwrap().contains("op=CREATE"));
                        assert!(url.query().unwrap().contains("overwrite=false"));
                        assert!(url.path().starts_with("/webhdfs/v1/data/.hive-"));
                        staged_path = url.path().to_owned();
                        (307, format!("Location: {url}&gateway_token=owned\r\n"), "")
                    }
                    2 => {
                        assert_eq!(method, "PUT");
                        assert_eq!(url.path(), staged_path);
                        assert!(url.query().unwrap().contains("gateway_token=owned"));
                        assert_eq!(body, b"4\tgold\n");
                        (upload_status, String::new(), "")
                    }
                    3 => {
                        assert_eq!(method, "PUT");
                        assert_eq!(url.path(), staged_path);
                        assert!(url.query().unwrap().contains("op=RENAME"));
                        let destination = url
                            .query_pairs()
                            .find(|(key, _)| key == "destination")
                            .unwrap()
                            .1
                            .into_owned();
                        let id = staged_path
                            .rsplit_once(".hive-")
                            .unwrap()
                            .1
                            .strip_suffix(".staging")
                            .unwrap();
                        assert_eq!(destination, format!("/data/part-{id}"));
                        (
                            200,
                            String::new(),
                            if rename_ok {
                                r#"{"boolean":true}"#
                            } else {
                                r#"{"boolean":false}"#
                            },
                        )
                    }
                    4 => {
                        assert_eq!(method, "DELETE");
                        assert_eq!(url.path(), staged_path);
                        assert!(url.query().unwrap().contains("recursive=false"));
                        (200, String::new(), r#"{"boolean":true}"#)
                    }
                    _ => unreachable!(),
                };
                write!(socket, "HTTP/1.1 {status} Test\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        (location, worker)
    }

    #[test]
    fn append_streams_exclusive_hidden_file_then_publishes() -> Result<()> {
        let (location, worker) = append_server(201, true);
        let mut file = tempfile::tempfile()?;
        file.write_all(b"4\tgold\n")?;
        append_file(&location, "alice", file)?;
        worker.join().unwrap();
        Ok(())
    }

    #[test]
    fn failed_publication_cleans_only_confirmed_staging_file() -> Result<()> {
        let (location, worker) = append_server(201, false);
        let mut file = tempfile::tempfile()?;
        file.write_all(b"4\tgold\n")?;
        assert!(
            append_file(&location, "alice", file)
                .unwrap_err()
                .to_string()
                .contains("rename")
        );
        worker.join().unwrap();
        Ok(())
    }

    #[test]
    fn failed_create_does_not_authorize_cleanup() -> Result<()> {
        let (location, worker) = append_server(403, true);
        let mut file = tempfile::tempfile()?;
        file.write_all(b"4\tgold\n")?;
        assert!(
            append_file(&location, "alice", file)
                .unwrap_err()
                .to_string()
                .contains("403")
        );
        worker.join().unwrap();
        Ok(())
    }

    #[test]
    fn append_rejects_oversized_file_before_connecting() -> Result<()> {
        let file = tempfile::tempfile()?;
        file.set_len(MAX_FILE + 1)?;
        assert!(
            append_file("webhdfs://127.0.0.1:1/data", "alice", file)
                .unwrap_err()
                .to_string()
                .contains("256 MiB")
        );
        Ok(())
    }

    fn server(
        responses: Vec<(&'static str, String, &'static str)>,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let location = format!("webhdfs://{}/data", listener.local_addr().unwrap());
        let worker = thread::spawn(move || {
            for (expected, status, body) in responses {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(socket.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                assert!(first.contains(expected), "unexpected HTTP request {first}");
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                }
                let status = status.replace("{origin}", &origin);
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        (location, worker)
    }

    #[test]
    fn directory_scan_uses_stat_listing_and_two_phase_open() -> Result<()> {
        let (location, worker) = server(vec![
            (
                "op=GETFILESTATUS",
                "200 OK".into(),
                r#"{"FileStatus":{"type":"DIRECTORY"}}"#,
            ),
            (
                "op=LISTSTATUS",
                "200 OK".into(),
                r#"{"FileStatuses":{"FileStatus":[{"type":"FILE","pathSuffix":"part-00000","length":6},{"type":"FILE","pathSuffix":"_SUCCESS"},{"type":"FILE","pathSuffix":".hidden"}]}}"#,
            ),
            (
                "/data/part-00000?op=OPEN&user.name=alice",
                "307 Temporary Redirect\r\nLocation: {origin}/webhdfs/data?token=owned".into(),
                "",
            ),
            ("/webhdfs/data?token=owned", "200 OK".into(), "1\tred\n"),
        ]);
        let mut rows = String::new();
        scan(&location, "alice", |reader| {
            reader.read_to_string(&mut rows)?;
            Ok(true)
        })?;
        worker.join().unwrap();
        assert_eq!(rows, "1\tred\n");
        Ok(())
    }

    #[test]
    fn redirect_cannot_leave_gateway() {
        let (location, worker) = server(vec![
            (
                "op=GETFILESTATUS",
                "200 OK".into(),
                r#"{"FileStatus":{"type":"FILE"}}"#,
            ),
            (
                "op=OPEN",
                "307 Temporary Redirect\r\nLocation: http://example.invalid/webhdfs/data".into(),
                "",
            ),
        ]);
        let error = scan(&location, "alice", |_| Ok(true)).unwrap_err();
        worker.join().unwrap();
        assert!(error.to_string().contains("origin"));
    }

    #[test]
    fn second_redirect_is_rejected_instead_of_read_as_empty_data() {
        let (location, worker) = server(vec![
            (
                "op=GETFILESTATUS",
                "200 OK".into(),
                r#"{"FileStatus":{"type":"FILE"}}"#,
            ),
            (
                "op=OPEN",
                "307 Temporary Redirect\r\nLocation: /webhdfs/data?token=a".into(),
                "",
            ),
            (
                "token=a",
                "307 Temporary Redirect\r\nLocation: /webhdfs/data?token=b".into(),
                "",
            ),
        ]);
        let error = scan(&location, "alice", |_| {
            panic!("visitor must not read a redirect")
        })
        .unwrap_err();
        worker.join().unwrap();
        assert!(error.to_string().contains("HTTP 200"));
    }

    #[test]
    fn visitor_can_stop_before_next_file() -> Result<()> {
        let (location, worker) = server(vec![
            (
                "op=GETFILESTATUS",
                "200 OK".into(),
                r#"{"FileStatus":{"type":"DIRECTORY"}}"#,
            ),
            (
                "op=LISTSTATUS",
                "200 OK".into(),
                r#"{"FileStatuses":{"FileStatus":[{"type":"FILE","pathSuffix":"b"},{"type":"FILE","pathSuffix":"a"}]}}"#,
            ),
            (
                "/data/a?op=OPEN",
                "307 Temporary Redirect\r\nLocation: /webhdfs/data?token=a".into(),
                "",
            ),
            ("token=a", "200 OK".into(), "first"),
        ]);
        let mut count = 0;
        scan(&location, "alice", |_| {
            count += 1;
            Ok(false)
        })?;
        worker.join().unwrap();
        assert_eq!(count, 1);
        Ok(())
    }

    #[test]
    fn invalid_and_traversing_locations_are_rejected() {
        for location in [
            "hdfs://localhost/a",
            "webhdfs://u:p@localhost/a",
            "webhdfs://localhost/a/../b",
            "webhdfs://localhost/%2e%2e/b",
            "webhdfs://localhost/a%2fb",
            "webhdfs://localhost/a?q=x",
            "webhdfs://localhost/a%00b",
        ] {
            assert!(parse_location(location).is_err(), "{location}");
        }
        let (_, path) = parse_location("webhdfs://localhost/a%20b/中文").unwrap();
        assert_eq!(path, vec!["a b", "中文"]);
    }

    #[test]
    fn stream_limit_reports_error_instead_of_silent_truncation() {
        let mut reader = LimitedRead {
            inner: &b"abc"[..],
            remaining: 2,
        };
        let mut bytes = Vec::new();
        assert!(reader.read_to_end(&mut bytes).is_err());
        assert_eq!(bytes, b"ab");
    }
}
