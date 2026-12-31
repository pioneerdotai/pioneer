//! Bounded RESP2 administration client. Never return protocol data in diagnostics.
use anyhow::{Result, bail, ensure};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    time::{Duration, timeout},
};

pub(crate) struct Admin(BufReader<TcpStream>);
const MAX: usize = 64 * 1024 * 1024;

impl Admin {
    pub async fn open(port: u16, secret: &str) -> Result<Self> {
        let socket = timeout(
            Duration::from_secs(2),
            TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)),
        )
        .await??;
        socket.set_nodelay(true)?;
        let mut client = Self(BufReader::new(socket));
        client.command(&["AUTH", "default", secret]).await?;
        Ok(client)
    }
    pub async fn command(&mut self, words: &[&str]) -> Result<Option<Vec<u8>>> {
        self.binary(&words.iter().map(|s| s.as_bytes()).collect::<Vec<_>>())
            .await
    }
    pub async fn binary(&mut self, args: &[&[u8]]) -> Result<Option<Vec<u8>>> {
        timeout(Duration::from_secs(10), async {
            self.send(args).await?;
            self.scalar().await
        })
        .await?
    }
    pub async fn wait_closed(mut self) {
        let _ = self.0.read_u8().await;
    }

    /// A dedicated OS instance outlives the Gateway. Retire grants left by a
    /// previous process before any new app is admitted. Leave other ACLs alone.
    pub async fn retire_leases(&mut self) -> Result<()> {
        timeout(Duration::from_secs(30), async {
            self.send(&[b"ACL", b"USERS"]).await?;
            let (kind, count) = self.header().await?;
            let count = count.parse::<usize>()?;
            ensure!(kind == b'*' && count <= 65536, "invalid KiviDB ACL list");
            let mut ids = Vec::new();
            for _ in 0..count {
                let bytes = self
                    .scalar()
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing KiviDB user"))?;
                if let Ok(id) = std::str::from_utf8(&bytes)
                    && super::validate(id).is_ok()
                {
                    ids.push(id.to_owned());
                }
            }
            for id in ids {
                self.command(&["ACL", "DELUSER", &id]).await?;
            }
            Ok(())
        })
        .await?
    }

    fn encode(data: &mut Vec<u8>, args: &[&[u8]]) {
        data.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            data.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            data.extend_from_slice(arg);
            data.extend_from_slice(b"\r\n");
        }
    }

    async fn send(&mut self, args: &[&[u8]]) -> Result<()> {
        let mut data = zeroize::Zeroizing::new(Vec::new());
        Self::encode(&mut data, args);
        self.0.get_mut().write_all(&data).await?;
        Ok(())
    }

    /// The caller bounds both the key count and the combined scan size.
    pub async fn memory_usage(&mut self, keys: &[Vec<u8>]) -> Result<i64> {
        let mut data = Vec::new();
        for key in keys {
            Self::encode(&mut data, &[b"MEMORY", b"USAGE", key]);
        }
        self.0.get_mut().write_all(&data).await?;
        let mut total = 0i64;
        for _ in keys {
            if let Some(size) = self.scalar().await? {
                total = total.saturating_add(String::from_utf8(size)?.parse()?);
            }
        }
        Ok(total)
    }

    async fn header(&mut self) -> Result<(u8, String)> {
        let mut line = Vec::new();
        (&mut self.0)
            .take(4096)
            .read_until(b'\n', &mut line)
            .await?;
        ensure!(
            line.len() >= 3 && line.ends_with(b"\r\n"),
            "invalid KiviDB response"
        );
        let kind = line[0];
        ensure!(kind != b'-', "KiviDB operation rejected");
        Ok((kind, String::from_utf8(line[1..line.len() - 2].to_vec())?))
    }
    async fn scalar(&mut self) -> Result<Option<Vec<u8>>> {
        let (kind, body) = self.header().await?;
        match kind {
            b'+' | b':' => Ok(Some(body.into_bytes())),
            b'$' if body == "-1" => Ok(None),
            b'$' => {
                let n = body.parse::<usize>()?;
                ensure!(n <= MAX, "KiviDB value exceeds administration limit");
                let mut bytes = vec![0; n + 2];
                self.0.read_exact(&mut bytes).await?;
                ensure!(bytes[n..] == *b"\r\n", "invalid KiviDB value");
                bytes.truncate(n);
                Ok(Some(bytes))
            }
            _ => bail!("unexpected KiviDB response"),
        }
    }
    pub async fn scan(&mut self, cursor: u64, prefix: &str) -> Result<(u64, Vec<Vec<u8>>)> {
        timeout(Duration::from_secs(10), async {
            self.send(&[
                b"SCAN",
                cursor.to_string().as_bytes(),
                b"MATCH",
                format!("{prefix}:*").as_bytes(),
                b"COUNT",
                b"128",
            ])
            .await?;
            ensure!(
                self.header().await? == (b'*', "2".into()),
                "invalid KiviDB scan"
            );
            let next = String::from_utf8(
                self.scalar()
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing cursor"))?,
            )?
            .parse::<u64>()?;
            let (kind, count) = self.header().await?;
            let n = count.parse::<usize>()?;
            ensure!(kind == b'*' && n <= 65536, "invalid KiviDB scan size");
            let mut keys = Vec::new();
            let start = format!("{prefix}:");
            let mut total = 0usize;
            for _ in 0..n {
                let key = self
                    .scalar()
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("missing key"))?;
                ensure!(
                    key.starts_with(start.as_bytes()),
                    "KiviDB namespace mismatch"
                );
                total = total.saturating_add(key.len());
                ensure!(total <= MAX, "oversized KiviDB scan batch");
                keys.push(key)
            }
            Ok((next, keys))
        })
        .await?
    }
}
