//! IRC connection as a byte pipe.
//!
//! One tokio task owns the socket: it surfaces every received line as an [`IrcEvent::Raw`] and writes
//! the lines the caller sends. It speaks no IRC itself — registration, CAP, PING replies and
//! liveness all belong to the caller.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{self, Instant};
use tokio_rustls::TlsConnector;

use crate::codec::{strip_crlf, Encoding, LineBuffer, MAX_RECEIVE_BUFFER};
use crate::error::IrcError;
use crate::pacing::SendPacer;

/// Covers the TCP connect and the TLS handshake together.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Lines written at once before pacing starts, then one per interval: 50 per 5 s sustained.
const SEND_BURST: u32 = 50;
const SEND_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Debug)]
pub struct IrcClientOptions {
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub encoding: Encoding,
}

impl IrcClientOptions {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
            tls: false,
            encoding: Encoding::UTF_8,
        }
    }
}

#[derive(Clone, Debug)]
pub enum IrcEvent {
    SocketConnected,
    /// A line received from the server. Lines the caller sends are not echoed.
    Raw {
        line: String,
    },
    /// The connection ended. Always the last event.
    Closed,
    /// Reported just before `Closed`.
    Error(String),
}

#[derive(Debug)]
enum ClientCommand {
    Send(String),
    Quit(Option<String>),
    Disconnect,
}

/// Handle to a connection. Dropping every clone closes it.
#[derive(Clone)]
pub struct IrcClient {
    commands: mpsc::Sender<ClientCommand>,
}

impl IrcClient {
    /// Starts connecting in the background; progress arrives on the returned receiver.
    pub fn connect(options: IrcClientOptions) -> (Self, mpsc::Receiver<IrcEvent>) {
        let (command_tx, command_rx) = mpsc::channel(64);
        let (event_tx, event_rx) = mpsc::channel(256);
        tokio::spawn(run(options, command_rx, event_tx));
        (
            Self {
                commands: command_tx,
            },
            event_rx,
        )
    }

    /// Lines are written in order; past a burst of 50 they are paced to 10 per second, and this waits
    /// while the outgoing queue is full.
    pub async fn send(&self, line: impl Into<String>) -> Result<(), IrcError> {
        self.command(ClientCommand::Send(line.into())).await
    }

    /// Sends `QUIT [:message]`, then closes the connection.
    pub async fn quit(&self, message: Option<String>) -> Result<(), IrcError> {
        self.command(ClientCommand::Quit(message)).await
    }

    /// Closes the connection without sending QUIT.
    pub async fn disconnect(&self) -> Result<(), IrcError> {
        self.command(ClientCommand::Disconnect).await
    }

    async fn command(&self, command: ClientCommand) -> Result<(), IrcError> {
        self.commands
            .send(command)
            .await
            .map_err(|_| IrcError::Closed)
    }
}

trait IoStream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> IoStream for T {}

async fn run(
    options: IrcClientOptions,
    mut commands: mpsc::Receiver<ClientCommand>,
    events: mpsc::Sender<IrcEvent>,
) {
    let result = match time::timeout(CONNECT_TIMEOUT, connect_socket(&options)).await {
        Ok(Ok(stream)) => {
            let _ = events.send(IrcEvent::SocketConnected).await;
            pump(stream, options.encoding, &mut commands, &events).await
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Err(IrcError::ConnectTimeout),
    };

    if let Err(error) = result {
        let _ = events.send(IrcEvent::Error(error.to_string())).await;
    }
    let _ = events.send(IrcEvent::Closed).await;
}

/// Moves lines both ways until either side closes the connection.
async fn pump(
    mut stream: Box<dyn IoStream>,
    encoding: Encoding,
    commands: &mut mpsc::Receiver<ClientCommand>,
    events: &mpsc::Sender<IrcEvent>,
) -> Result<(), IrcError> {
    let mut read_buf = vec![0u8; 8192];
    let mut lines = LineBuffer::default();
    let mut pacer = SendPacer::new(SEND_BURST, SEND_INTERVAL, Instant::now());
    // One line waits here for its turn; the rest wait in `commands`, so a flood pushes back on the sender
    let mut paced_line: Option<String> = None;

    loop {
        let send_at = pacer.ready_at(Instant::now());
        tokio::select! {
            read = stream.read(&mut read_buf) => {
                let n = read?;
                if n == 0 {
                    return Ok(());
                }
                lines.extend(&read_buf[..n]);
                while let Some(line) = lines.next_line(encoding) {
                    let _ = events.send(IrcEvent::Raw { line }).await;
                }
                if lines.len() > MAX_RECEIVE_BUFFER {
                    return Err(IrcError::BufferOverflow);
                }
            }

            () = time::sleep_until(send_at), if paced_line.is_some() => {
                if let Some(line) = paced_line.take() {
                    pacer.consume(Instant::now());
                    write_line(&mut stream, &line, encoding).await?;
                }
            }

            command = commands.recv(), if paced_line.is_none() => match command {
                Some(ClientCommand::Send(line)) => paced_line = Some(line),
                Some(ClientCommand::Quit(message)) => {
                    let quit = message.map_or_else(|| "QUIT".to_owned(), |text| format!("QUIT :{text}"));
                    // The connection ends either way, so a failed goodbye is not an error
                    let _ = write_line(&mut stream, &quit, encoding).await;
                    let _ = stream.shutdown().await;
                    return Ok(());
                }
                Some(ClientCommand::Disconnect) | None => return Ok(()),
            },
        }
    }
}

async fn write_line(
    stream: &mut (impl AsyncWrite + Unpin),
    line: &str,
    encoding: Encoding,
) -> std::io::Result<()> {
    let mut bytes = encoding.encode(&strip_crlf(line));
    bytes.extend_from_slice(b"\r\n");
    stream.write_all(&bytes).await?;
    stream.flush().await
}

async fn connect_socket(options: &IrcClientOptions) -> Result<Box<dyn IoStream>, IrcError> {
    let tcp = TcpStream::connect((options.host.as_str(), options.port)).await?;
    if !options.tls {
        return Ok(Box::new(tcp));
    }

    let server_name = ServerName::try_from(options.host.clone())
        .map_err(|e| IrcError::InvalidHostname(format!("{}: {e}", options.host)))?;

    let tls = TlsConnector::from(tls_config().await?)
        .connect(server_name, tcp)
        .await
        .map_err(|e| IrcError::Tls(e.to_string()))?;

    Ok(Box::new(tls))
}

/// Built once: reading the system trust store is slow blocking I/O. A failure is not cached, so the next
/// connection tries again.
async fn tls_config() -> Result<Arc<ClientConfig>, IrcError> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    if let Some(config) = CONFIG.get() {
        return Ok(config.clone());
    }
    let built = tokio::task::spawn_blocking(build_tls_config)
        .await
        .map_err(|e| IrcError::Tls(e.to_string()))??;
    Ok(CONFIG.get_or_init(|| built).clone())
}

fn build_tls_config() -> Result<Arc<ClientConfig>, IrcError> {
    // rustls deprecates the ring provider in favour of aws-lc-rs; ring is kept for mobile builds.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| IrcError::Tls(e.to_string()))?
        .with_root_certificates(root_store()?)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[cfg(not(any(target_os = "android", target_os = "ios")))]
fn root_store() -> Result<RootCertStore, IrcError> {
    let native = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    // A store usually holds a few unreadable entries; only an empty result means TLS cannot work
    let (added, _ignored) = roots.add_parsable_certificates(native.certs);
    if added == 0 {
        return Err(IrcError::NoTrustedRoots(format!("{:?}", native.errors)));
    }
    Ok(roots)
}

/// Mobile trust stores live in the OS keychain/KeyStore, which rustls-native-certs can't read.
#[cfg(any(target_os = "android", target_os = "ios"))]
fn root_store() -> Result<RootCertStore, IrcError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_store_holds_the_system_certificates() {
        assert!(!root_store().unwrap().is_empty());
    }
}
