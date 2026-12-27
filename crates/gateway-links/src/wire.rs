//! A separate binary WebSocket. A SPAKE2 exchange turns the human code
//! into a one-session PSK. Resumption uses an independent random link PSK.
//! Only authenticated Noise transport frames carry identity or operations.
use crate::{Result, ssh};
use axum::extract::ws::{Message as ServerMessage, WebSocket};
use futures_util::{SinkExt, StreamExt};
use pioneer_protocol::{GatewayBaseUrl, gateway_links::*};
use serde::{Deserialize, Serialize};
use spake2::{Ed25519Group, Identity, Password, Spake2};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use zeroize::Zeroizing;

pub const PATH: &str = "/gateway-links/v1";
pub const LIMIT: usize = 4096;
const VERSION: u8 = 1;
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}
type Ws = WebSocketStream<MaybeTlsStream<Box<dyn Stream>>>;

enum Socket {
    Server(Box<WebSocket>),
    Client(Box<Ws>, Option<ssh::Tunnel>),
}

#[derive(Serialize, Deserialize)]
pub struct LinkIdentity {
    #[serde(flatten)]
    pub machine: Machine,
    #[serde(default)]
    pub catalog: u8,
    #[serde(default)]
    pub catalog_pages: bool,
    #[serde(default)]
    pub tasks: u8,
    #[serde(default)]
    pub composer: bool,
    #[serde(default)]
    pub model_presentation: bool,
    #[serde(default)]
    pub resources: bool,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub attached: u8,
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

pub struct Channel {
    pub composer: bool,
    pub model_presentation: bool,
    pub resources: bool,
    pub attached: u8,
    pub catalog: bool,
    pub catalog_pages: bool,
    pub tasks: bool,
    socket: Socket,
    cipher: snow::TransportState,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Frame {
    Identify(LinkIdentity),
    TaskPart {
        id: u64,
        response: bool,
        offset: usize,
        last: bool,
        data: String,
    },
    TaskFailed {
        id: u64,
        problem: Problem,
    },
    Catalog {
        id: u64,
        query: crate::Query,
    },
    Part {
        id: u64,
        offset: usize,
        last: bool,
        data: String,
    },
    Failed {
        id: u64,
        problem: Problem,
    },
    Commit {
        token: String,
        key: [u8; 32],
    },
    Accepted,
    Reject(Problem),
    Preview,
    Probe,
    Start,
    Ping,
    Pong,
    Pause,
    Revoke,
}

impl Socket {
    async fn send(&mut self, data: Vec<u8>) -> Result<()> {
        match self {
            Self::Server(ws) => ws
                .send(ServerMessage::Binary(data.into()))
                .await
                .map_err(|_| Problem::Unreachable),
            Self::Client(ws, _) => ws
                .send(Message::Binary(data.into()))
                .await
                .map_err(|_| Problem::Unreachable),
        }
    }
    async fn read(&mut self) -> Result<Vec<u8>> {
        loop {
            match self {
                Self::Server(ws) => match ws.recv().await {
                    Some(Ok(ServerMessage::Binary(b))) if b.len() <= LIMIT => return Ok(b.to_vec()),
                    Some(Ok(ServerMessage::Ping(_) | ServerMessage::Pong(_))) => continue,
                    _ => return Err(Problem::Unreachable),
                },
                Self::Client(ws, tunnel) => match ws.next().await {
                    Some(Ok(Message::Binary(b))) if b.len() <= LIMIT => return Ok(b.to_vec()),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => {
                        return Err(if tunnel.is_some() {
                            Problem::Ssh
                        } else {
                            Problem::Unreachable
                        });
                    }
                },
            }
        }
    }
}

pub fn normalize(route: &Route) -> Result<GatewayBaseUrl> {
    if route.address.len() > 1024 {
        return Err(Problem::InvalidAddress);
    }
    let base =
        GatewayBaseUrl::parse_presentation(&route.address).map_err(|_| Problem::InvalidAddress)?;
    let url = base.websocket_url();
    if route.ssh.is_none()
        && (url
            .host_str()
            .is_some_and(|s| s.trim_end_matches('.').eq_ignore_ascii_case("localhost"))
            || url.host().is_some_and(|h| match h {
                url::Host::Ipv4(ip) => ip.is_loopback() || ip.is_unspecified(),
                url::Host::Ipv6(ip) => ip.is_loopback() || ip.is_unspecified(),
                _ => false,
            }))
    {
        return Err(Problem::LocalAddress);
    }
    Ok(base)
}

async fn dial(route: &Route) -> Result<Socket> {
    let base = normalize(route)?;
    let address = base.socket_address_input();
    #[cfg(test)]
    let address = address.replace("gateway.test:", "127.0.0.1:");
    let url = base
        .websocket_url()
        .join(PATH.trim_start_matches('/'))
        .map_err(|_| Problem::InvalidAddress)?;
    let mut tunnel = None;
    let stream: Box<dyn Stream> = if let Some(spec) = &route.ssh {
        let mut t = ssh::open(spec, &address).await?;
        let io = tokio::io::join(
            t.child.stdout.take().ok_or(Problem::Ssh)?,
            t.child.stdin.take().ok_or(Problem::Ssh)?,
        );
        tunnel = Some(t);
        Box::new(io)
    } else {
        let mut candidates = tokio::net::lookup_host(&address)
            .await
            .map_err(|_| Problem::Unreachable)?
            .take(32)
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return Err(Problem::Unreachable);
        }
        // Dial the resolved addresses we validated, without a second DNS lookup.
        candidates.retain(|addr| {
            let ip = addr.ip().to_canonical();
            if cfg!(test) && base.as_str().starts_with("http://gateway.test:") {
                return ip.is_loopback();
            }
            !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast()
        });
        if candidates.is_empty() {
            return Err(Problem::LocalAddress);
        }
        Box::new(
            tokio::net::TcpStream::connect(candidates.as_slice())
                .await
                .map_err(|_| Problem::Unreachable)?,
        )
    };
    let config = WebSocketConfig::default()
        .max_frame_size(Some(LIMIT))
        .max_message_size(Some(LIMIT));
    let (ws, _) =
        tokio_tungstenite::client_async_tls_with_config(url.as_str(), stream, Some(config), None)
            .await
            .map_err(|e| match e {
                tokio_tungstenite::tungstenite::Error::Http(response) => {
                    match response.status().as_u16() {
                        429 => Problem::Busy,
                        401 | 403 => Problem::Forbidden,
                        404 | 405 | 426 => Problem::Incompatible,
                        // A starting Gateway returns 503. A Relay may also
                        // temporarily lack a tunnel to its upstream.
                        _ => Problem::Unreachable,
                    }
                }
                _ if tunnel.is_some() => Problem::Ssh,
                _ => Problem::Unreachable,
            })?;
    Ok(Socket::Client(Box::new(ws), tunnel))
}

pub enum Request {
    Pair,
    Resume(String),
}
pub struct Hello(Socket);
impl Hello {
    pub async fn receive(ws: WebSocket) -> Result<(Self, Request)> {
        let mut socket = Socket::Server(Box::new(ws));
        let msg = socket.read().await?;
        let req = match msg.as_slice() {
            [VERSION, 0] => Request::Pair,
            [VERSION, 1, token @ ..] if token.len() == 32 => Request::Resume(
                String::from_utf8(token.to_owned()).map_err(|_| Problem::Incompatible)?,
            ),
            _ => return Err(Problem::Incompatible),
        };
        Ok((Self(socket), req))
    }

    pub async fn accept(mut self, code: Option<&str>, key: Option<&[u8; 32]>) -> Result<Channel> {
        let derived;
        let psk = if let Some(code) = code {
            derived = exchange(&mut self.0, code, false).await?;
            &*derived
        } else {
            key.ok_or(Problem::InvalidCode)?
        };
        Channel::handshake(self.0, false, psk).await
    }
}

async fn exchange(socket: &mut Socket, code: &str, initiator: bool) -> Result<Zeroizing<[u8; 32]>> {
    let a = Identity::new(b"Pioneer/link/1/dial");
    let b = Identity::new(b"Pioneer/link/1/accept");
    let pw = Password::new(code.as_bytes());
    let (state, msg) = if initiator {
        Spake2::<Ed25519Group>::start_a(&pw, &a, &b)
    } else {
        Spake2::<Ed25519Group>::start_b(&pw, &a, &b)
    };
    socket.send(msg).await?;
    let other = socket.read().await?;
    let key = Zeroizing::new(state.finish(&other).map_err(|_| Problem::InvalidCode)?);
    Ok(Zeroizing::new(
        key.as_slice()
            .try_into()
            .map_err(|_| Problem::InvalidCode)?,
    ))
}

impl Channel {
    async fn handshake(mut socket: Socket, initiator: bool, key: &[u8; 32]) -> Result<Self> {
        let err = |_| Problem::InvalidCode;
        let builder = snow::Builder::new(
            "Noise_NNpsk0_25519_ChaChaPoly_SHA256"
                .parse()
                .map_err(err)?,
        )
        .prologue(b"Pioneer/gateway-links/v1")
        .map_err(err)?
        .psk(0, key)
        .map_err(err)?;
        let mut state = if initiator {
            builder.build_initiator()
        } else {
            builder.build_responder()
        }
        .map_err(err)?;
        let mut buf = vec![0; LIMIT];
        while !state.is_handshake_finished() {
            if state.is_my_turn() {
                let n = state.write_message(&[], &mut buf).map_err(err)?;
                socket.send(buf[..n].to_vec()).await?;
            } else {
                let bytes = socket.read().await?;
                state.read_message(&bytes, &mut buf).map_err(err)?;
            }
        }
        Ok(Self {
            socket,
            catalog: false,
            catalog_pages: false,
            composer: false,
            model_presentation: false,
            resources: false,
            tasks: false,
            attached: 0,
            cipher: state.into_transport_mode().map_err(err)?,
        })
    }

    pub async fn pair(route: &Route, code: &str) -> Result<Self> {
        let mut socket = dial(route).await?;
        socket.send(vec![VERSION, 0]).await?;
        let key = exchange(&mut socket, code, true)
            .await
            .map_err(|_| Problem::InvalidCode)?;
        Self::handshake(socket, true, &key)
            .await
            .map_err(|_| Problem::InvalidCode)
    }

    pub async fn resume(route: &Route, token: &str, key: &[u8; 32]) -> Result<Self> {
        let mut socket = dial(route).await?;
        let mut hello = vec![VERSION, 1];
        hello.extend(token.as_bytes());
        socket.send(hello).await?;
        Self::handshake(socket, true, key)
            .await
            .map_err(|_| Problem::WrongGateway)
    }

    pub async fn send(&mut self, frame: Frame) -> Result<()> {
        let plain = Zeroizing::new(serde_json::to_vec(&frame).map_err(|_| Problem::Incompatible)?);
        let mut buf = vec![0; LIMIT];
        let n = self
            .cipher
            .write_message(&plain, &mut buf)
            .map_err(|_| Problem::Incompatible)?;
        buf.truncate(n);
        self.socket.send(buf).await
    }
    pub async fn read(&mut self) -> Result<Frame> {
        let data = self.socket.read().await?;
        let mut buf = Zeroizing::new(vec![0; LIMIT]);
        let n = self
            .cipher
            .read_message(&data, &mut buf)
            .map_err(|_| Problem::Incompatible)?;
        let frame = serde_json::from_slice(&buf[..n]).map_err(|_| Problem::Incompatible)?;
        match frame {
            Frame::Reject(p) => Err(p),
            Frame::Pause => Err(Problem::Paused),
            Frame::Revoke => Err(Problem::Revoked),
            _ => Ok(frame),
        }
    }
}
