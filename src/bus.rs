use std::{
    collections::{BTreeMap, btree_map::Entry},
    net::{Ipv4Addr, TcpStream},
    sync::Mutex,
};

use tungstenite::{Message, WebSocket};

pub static CLIENT_BUS_TREE: Mutex<BTreeMap<(Ipv4Addr, String), ClientBus>> =
    Mutex::new(BTreeMap::new());

/**
 Window data message formats:
 - Complete refresh:
 - - `WINDOW_DATA[!]`
 - - `[<window_id>]<window_data>` repeated for each window
 - Partial refresh:
 - - `WINDOW_DATA[<window_id>]`
 - - `<window_data>` for the specified window
*/
#[derive(Default)]
pub struct ClientBus {
    pub client_socket: Option<WebSocket<TcpStream>>,
    pub window_data: BTreeMap<u32, String>,
}

impl ClientBus {
    pub fn set_window_data(&mut self, window_id: u32, new_data: String) -> eyre::Result<()> {
        match self.window_data.entry(window_id) {
            Entry::Vacant(vacant) => {
                vacant.insert(new_data);
            }
            Entry::Occupied(mut occupied) => {
                *occupied.get_mut() = new_data;
            }
        }
        self.send_window_data(window_id)
    }

    pub fn refresh_window_data(&mut self) -> eyre::Result<()> {
        println!("refreshing window data");
        if self.client_socket.is_none() {
            return Ok(());
        }
        let client_socket = self.client_socket.as_mut().unwrap();
        client_socket.send(Message::text("WINDOW_DATA[!]"))?;
        let data = self
            .window_data
            .iter()
            .fold(String::new(), |acc, (id, data)| {
                format!("{acc}[{id}]{data}")
            });
        client_socket.send(Message::text(data))?;
        Ok(())
    }

    pub fn send_window_data(&mut self, window_id: u32) -> eyre::Result<()> {
        if self.client_socket.is_none() {
            return Ok(());
        }
        let client_socket = self.client_socket.as_mut().unwrap();
        client_socket.send(Message::text(format!("WINDOW_DATA[{}]", window_id)))?;
        let window_data = self.window_data.get(&window_id).unwrap();
        client_socket.send(Message::text(window_data))?;
        Ok(())
    }
}
