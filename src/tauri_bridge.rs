//! Tauri commands that expose [`IrcClient`] to the app's `tauriTransport.ts`, shared by every shell.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use tauri::ipc::Channel;
use tauri::{AppHandle, Manager, Runtime, State};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{Encoding, IrcClient, IrcClientOptions, IrcEvent};

pub type ConnectionId = String;

/// Open IRC connections by id. Register it with `.manage(IrcState::default())`.
#[derive(Default)]
pub struct IrcState {
    connections: Mutex<HashMap<ConnectionId, IrcClient>>,
}

impl IrcState {
    async fn insert(&self, id: ConnectionId, client: IrcClient) {
        self.connections.lock().await.insert(id, client);
    }

    /// The handle is a cheap clone, so the lock isn't held while sending.
    async fn get(&self, id: &str) -> Option<IrcClient> {
        self.connections.lock().await.get(id).cloned()
    }

    async fn remove(&self, id: &str) -> Option<IrcClient> {
        self.connections.lock().await.remove(id)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectArgs {
    host: String,
    port: u16,
    #[serde(default)]
    tls: bool,
    encoding: Option<String>,
}

impl TryFrom<ConnectArgs> for IrcClientOptions {
    type Error = String;

    fn try_from(args: ConnectArgs) -> Result<Self, Self::Error> {
        let encoding = match args.encoding.as_deref() {
            None => Encoding::UTF_8,
            Some(label) => {
                Encoding::for_label(label).ok_or_else(|| format!("unknown encoding: {label}"))?
            }
        };
        Ok(Self {
            host: args.host,
            port: args.port,
            tls: args.tls,
            encoding,
        })
    }
}

/// Event payload consumed by `core/src/network/irc/tauriTransport.ts`.
#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClientEvent {
    SocketConnected,
    Raw { line: String },
    Closed,
    Error { message: String },
}

impl From<IrcEvent> for ClientEvent {
    fn from(event: IrcEvent) -> Self {
        match event {
            IrcEvent::SocketConnected => ClientEvent::SocketConnected,
            IrcEvent::Raw { line } => ClientEvent::Raw { line },
            IrcEvent::Closed => ClientEvent::Closed,
            IrcEvent::Error(message) => ClientEvent::Error { message },
        }
    }
}

/// Opens a byte pipe to the server; the core kernel drives the whole IRC conversation over it.
#[tauri::command]
pub async fn irc_connect<R: Runtime>(
    app: AppHandle<R>,
    state: State<'_, IrcState>,
    options: ConnectArgs,
    on_event: Channel<ClientEvent>,
) -> Result<ConnectionId, String> {
    let (client, mut events) = IrcClient::connect(options.try_into()?);
    let id: ConnectionId = Uuid::new_v4().to_string();
    state.insert(id.clone(), client).await;

    let connection_id = id.clone();
    // `on_event` already has its handler, and events wait in the client's channel until read, so none are lost
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            let is_closed = matches!(event, IrcEvent::Closed);
            let _ = on_event.send(event.into());
            if is_closed {
                break;
            }
        }
        app.state::<IrcState>().remove(&connection_id).await;
    });

    Ok(id)
}

#[tauri::command]
pub async fn irc_send(
    state: State<'_, IrcState>,
    id: ConnectionId,
    line: String,
) -> Result<(), String> {
    let client = state
        .get(&id)
        .await
        .ok_or_else(|| unknown_connection(&id))?;
    client.send(line).await.map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn irc_disconnect(state: State<'_, IrcState>, id: ConnectionId) -> Result<(), String> {
    let client = state
        .remove(&id)
        .await
        .ok_or_else(|| unknown_connection(&id))?;
    client.disconnect().await.map_err(|e| e.to_string())
}

fn unknown_connection(id: &str) -> String {
    format!("unknown connection: {id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(encoding: Option<&str>) -> ConnectArgs {
        ConnectArgs {
            host: "irc.example.com".into(),
            port: 6697,
            tls: true,
            encoding: encoding.map(Into::into),
        }
    }

    fn encoding_of(encoding: Option<&str>) -> Result<Encoding, String> {
        IrcClientOptions::try_from(args(encoding)).map(|options| options.encoding)
    }

    #[test]
    fn raw_event_serializes_to_type_and_line() {
        let json = serde_json::to_string(&ClientEvent::Raw {
            line: ":srv 001 me :hi".into(),
        })
        .unwrap();
        assert_eq!(json, r#"{"type":"raw","line":":srv 001 me :hi"}"#);
    }

    #[test]
    fn variant_tags_are_camelcase() {
        assert_eq!(
            serde_json::to_string(&ClientEvent::SocketConnected).unwrap(),
            r#"{"type":"socketConnected"}"#
        );
        assert_eq!(
            serde_json::to_string(&ClientEvent::Closed).unwrap(),
            r#"{"type":"closed"}"#
        );
        assert_eq!(
            serde_json::to_string(&ClientEvent::Error {
                message: "boom".into()
            })
            .unwrap(),
            r#"{"type":"error","message":"boom"}"#
        );
    }

    #[test]
    fn encoding_defaults_to_utf8() {
        assert_eq!(encoding_of(None), Ok(Encoding::UTF_8));
    }

    #[test]
    fn encoding_label_is_case_insensitive() {
        assert_eq!(encoding_of(Some("CP1251")), encoding_of(Some("cp1251")));
        assert_ne!(encoding_of(Some("CP1251")), Ok(Encoding::UTF_8));
    }

    #[test]
    fn unknown_encoding_is_refused() {
        assert_eq!(
            encoding_of(Some("klingon")),
            Err("unknown encoding: klingon".to_owned())
        );
    }
}
