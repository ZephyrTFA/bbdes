use crate::bus::ClientBus;
use byondapi::value::ByondValue;
use eyre::{bail, eyre};
use rand::distr::{Alphanumeric, SampleString};
use std::{
    collections::btree_map::Entry,
    io::ErrorKind,
    net::{IpAddr, Ipv4Addr, TcpListener, TcpStream},
    sync::{Mutex, atomic::AtomicBool},
    thread::{sleep, spawn},
    time::Duration,
};
use tungstenite::Message;

mod bus;
mod byond;

#[byondapi::bind]
fn bbdes_init(bind_addr: ByondValue) -> eyre::Result<ByondValue> {
    if SERVER_KA
        .lock()
        .map_err(|e| eyre!("failed to obtain lock: {}", e))?
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        bail!("server already initialized");
    }
    SERVER_KA
        .lock()
        .map_err(|e| eyre!("failed to obtain lock: {}", e))?
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let server = TcpListener::bind(bind_addr.get_string()?)?;
    server.set_nonblocking(true)?;
    spawn(|| server_loop(server));
    println!("server initialized");
    Ok(ByondValue::null())
}

#[byondapi::bind]
fn bbdes_shutdown() -> eyre::Result<ByondValue> {
    SERVER_KA
        .lock()
        .map_err(|e| eyre!("failed to obtain lock: {}", e))?
        .store(false, std::sync::atomic::Ordering::Relaxed);
    bus::CLIENT_BUS_TREE
        .lock()
        .map_err(|e| eyre!("failed to obtain lock: {}", e))?
        .clear();
    println!("server shutdown");
    Ok(ByondValue::null())
}

#[byondapi::bind]
fn bbdes_push_window_data(
    client_addr: ByondValue,
    client_key: ByondValue,
    window_id: ByondValue,
    window_data: ByondValue,
) -> eyre::Result<ByondValue> {
    let client_addr = match client_addr.get_string()?.parse::<Ipv4Addr>() {
        Ok(client_addr) => client_addr,
        Err(e) => {
            bail!("invalid client address: {e}");
        }
    };
    let client_key = client_key.get_string()?;
    let window_id = window_id.get_number()? as u32;
    let window_data = window_data.get_string()?;
    let mut client_bus_tree_mtx = match bus::CLIENT_BUS_TREE.lock() {
        Ok(bus) => bus,
        Err(e) => {
            println!("failed to obtain lock: {}", e);
            return Ok(ByondValue::null());
        }
    };
    if let Entry::Vacant(e) = client_bus_tree_mtx.entry((client_addr, client_key.clone())) {
        e.insert(ClientBus::default());
    }
    let client_bus = client_bus_tree_mtx
        .get_mut(&(client_addr, client_key))
        .unwrap();
    client_bus.set_window_data(window_id, window_data)?;
    Ok(ByondValue::null())
}

#[byondapi::bind]
fn bbdes_random_client_key(key_length: ByondValue) -> eyre::Result<ByondValue> {
    let key_length = key_length.get_number()? as usize;
    if key_length < 1 {
        bail!("key length must be at least 1");
    }
    let mut key = Alphanumeric.sample_string(&mut rand::rng(), key_length);
    key.shrink_to_fit();
    Ok(ByondValue::new_str(key).unwrap())
}

fn accept_client(client_stream: TcpStream, client_addr: Ipv4Addr) {
    let mut client = match tungstenite::accept(client_stream) {
        Ok(client_socket) => client_socket,
        Err(e) => {
            println!("failed to accept client socket: {e}");
            return;
        }
    };
    let client_key_message = match client.read() {
        Ok(client_key) => client_key,
        Err(e) => {
            println!("failed to read initial frame for client key: {e}");
            return;
        }
    };
    if !client_key_message.is_text() {
        println!("invalid client key message: {client_key_message:?}");
        return;
    }
    let client_key = client_key_message.into_text().unwrap().to_string();
    let mut client_bus_tree_mtx = match bus::CLIENT_BUS_TREE.lock() {
        Ok(bus) => bus,
        Err(e) => {
            println!("Server loop error: {e}");
            return;
        }
    };
    #[cfg(debug_assertions)]
    if client_addr.is_loopback() && client_key == "0" {
        client_bus_tree_mtx.insert((client_addr, client_key.clone()), ClientBus::default());
        println!("accepting debug peer: {}", client_addr);
    }
    let client_bus = match client_bus_tree_mtx.get_mut(&(client_addr, client_key.clone())) {
        Some(client_bus) => client_bus,
        None => {
            drop(client_bus_tree_mtx);
            println!(
                "rejecting unknown peer due to bad client key: {} ({})",
                client_addr, client_key
            );
            return;
        }
    };
    client_bus.client_socket = Some(client);
    match client_bus.refresh_window_data() {
        Ok(_) => {}
        Err(e) => {
            println!("failed to send initial window data to client: {e}");
        }
    }
    drop(client_bus_tree_mtx);
    println!("accepted peer: {} {}", client_addr, client_key);
}

fn server_loop(server: TcpListener) {
    println!("Server loop start");
    while match SERVER_KA.lock() {
        Ok(ka) => ka.load(std::sync::atomic::Ordering::Relaxed),
        Err(e) => {
            println!("Server loop abort: {e}");
            false
        }
    } {
        let (client_socket, client_addr) = match server.accept() {
            Ok((stream, addr)) => (
                stream,
                match addr.ip() {
                    IpAddr::V4(v4) => v4,
                    IpAddr::V6(_) => {
                        println!("IPv6 not supported");
                        continue;
                    }
                },
            ),
            Err(e) => {
                if e.kind() == ErrorKind::WouldBlock {
                    sleep(Duration::from_millis(250));
                    continue;
                }
                println!("Server loop error: {e}");
                continue;
            }
        };
        println!("received peer stream: {}", client_addr);
        spawn(move || accept_client(client_socket, client_addr));
    }
    println!("Server loop finished");
}

static SERVER_KA: Mutex<AtomicBool> = Mutex::new(AtomicBool::new(false));

#[allow(unused)]
fn main() {
    let mut websocket = tungstenite::connect("ws://127.0.0.1:3344").unwrap().0;
    println!("WebSocket opened");
    websocket.send(Message::text("0")).unwrap();
    websocket.flush().unwrap();
    println!("{}", websocket.read().unwrap().into_text().unwrap());
    println!("{}", websocket.read().unwrap().into_text().unwrap());
}
