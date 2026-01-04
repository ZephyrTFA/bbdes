use base64::{Engine, prelude::BASE64_STANDARD};
use flate2::{Compression, write::GzEncoder};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    io::Write,
    mem::take,
    net::{Ipv4Addr, TcpStream},
    sync::Mutex,
};
use tungstenite::{Message, WebSocket};

pub static CLIENT_BUS_TREE: Mutex<BTreeMap<(Ipv4Addr, String), ClientBus>> =
    Mutex::new(BTreeMap::new());

#[derive(Default)]
pub struct ClientBus {
    pub window_socket: BTreeMap<String, WebSocket<TcpStream>>,
    pub window_data: BTreeMap<String, String>,
}

impl ClientBus {
    pub fn set_window_data(&mut self, window_id: String, data_raw: String) -> eyre::Result<()> {
        let mut gz_encoder = GzEncoder::new(vec![], Compression::new(9));
        gz_encoder.write_all(data_raw.as_bytes())?;
        let encoded_data = BASE64_STANDARD.encode(gz_encoder.finish()?);
        match self.window_data.entry(window_id.clone()) {
            Entry::Vacant(vacant) => {
                vacant.insert(encoded_data);
            }
            Entry::Occupied(mut occupied) => {
                *occupied.get_mut() = encoded_data;
            }
        }
        self.send_window_data(window_id)?;
        Ok(())
    }

    pub fn send_window_data(&mut self, window_id: String) -> eyre::Result<()> {
        if !self.window_socket.contains_key(&window_id) {
            return Ok(());
        }
        let window_socket = self.window_socket.get_mut(&window_id).unwrap();
        window_socket.send(Message::text(format!(
            "DATA\0{window_id}\0{}",
            self.window_data[&window_id]
        )))?;
        window_socket.flush()?;
        Ok(())
    }

    pub fn drop_client(&mut self) {
        for mut window_socket in take(&mut self.window_socket).into_values() {
            window_socket.close(None).ok();
            window_socket.flush().ok();
        }
    }
}
