//! IRC byte-pipe transport for Simple Irc Client.
//!
//! [`IrcClient`] connects to an IRC server over TCP or TLS, surfaces every received line and writes
//! the lines it is given. The app's kernel owns the IRC conversation itself.

mod client;
mod codec;
pub mod error;
mod pacing;
#[cfg(feature = "tauri")]
pub mod tauri_bridge;

pub use client::{IrcClient, IrcClientOptions, IrcEvent};
pub use codec::Encoding;
pub use error::IrcError;
// At the crate root, beside the macros `#[tauri::command]` exports there, so `generate_handler!` finds both
#[cfg(feature = "tauri")]
pub use tauri_bridge::{irc_connect, irc_disconnect, irc_send};
