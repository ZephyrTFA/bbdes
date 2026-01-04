use crate::bus::ClientBus;
use byondapi::value::ByondValue;
use env_logger::Target;
use eyre::{bail, eyre};
use log::{LevelFilter, debug, error, info, warn};
use rand::distr::{Alphanumeric, SampleString};
use std::{
    collections::btree_map::Entry,
    fs::OpenOptions,
    io::ErrorKind,
    net::{IpAddr, Ipv4Addr, TcpListener, TcpStream},
    sync::{Mutex, atomic::AtomicBool},
    thread::{sleep, spawn},
    time::Duration,
};
use tungstenite::Message;

mod bus;
mod byond;

fn init_logger(path: String) -> eyre::Result<()> {
    env_logger::builder()
        .filter_level(LevelFilter::Info)
        .parse_default_env()
        .target(Target::Pipe(Box::new(
            OpenOptions::new().append(true).create(true).open(path)?,
        )))
        .try_init()?;
    Ok(())
}

#[byondapi::bind]
fn bbdes_init(bind_addr: ByondValue, log_override: ByondValue) -> eyre::Result<ByondValue> {
    println!("bbdes_init called");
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
    let log_file_path = if log_override.is_str() {
        log_override.get_string()?
    } else {
        "bbdes.log".to_string()
    };
    init_logger(log_file_path)?;
    let server = TcpListener::bind(bind_addr.get_string()?)?;
    server.set_nonblocking(true)?;
    spawn(|| server_loop(server));
    info!("server initialized");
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
    info!("server shutdown");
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
    let window_id = window_id.get_string()?;
    let window_data = window_data.get_string()?;
    let mut client_bus_tree_mtx = match bus::CLIENT_BUS_TREE.lock() {
        Ok(bus) => bus,
        Err(e) => {
            error!("failed to obtain lock: {}", e);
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
fn bbdes_drop_client(client_addr: ByondValue, client_key: ByondValue) -> eyre::Result<ByondValue> {
    let client_addr = match client_addr.get_string()?.parse::<Ipv4Addr>() {
        Ok(client_addr) => client_addr,
        Err(e) => {
            bail!("invalid client address: {e}");
        }
    };
    let client_key = client_key.get_string()?;
    let mut client_bus_tree_mtx = match bus::CLIENT_BUS_TREE.lock() {
        Ok(bus) => bus,
        Err(e) => {
            error!("failed to obtain lock: {}", e);
            return Ok(ByondValue::null());
        }
    };
    if !client_bus_tree_mtx.contains_key(&(client_addr, client_key.clone())) {
        return Ok(ByondValue::null());
    }
    let client_bus = client_bus_tree_mtx
        .get_mut(&(client_addr, client_key.clone()))
        .unwrap();
    client_bus.drop_client();
    client_bus_tree_mtx.remove(&(client_addr, client_key));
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
            warn!("failed to accept client socket: {e}");
            return;
        }
    };
    let client_key_message = match client.read() {
        Ok(client_key) => client_key,
        Err(e) => {
            warn!("failed to read initial frame for client key: {e}");
            return;
        }
    };
    if !client_key_message.is_text() {
        warn!("invalid client key message: {client_key_message:?}");
        return;
    }
    let client_window_id = match client.read() {
        Ok(client_window_id) => client_window_id,
        Err(e) => {
            warn!("failed to read initial frame for client window id: {e}");
            return;
        }
    };
    if !client_window_id.is_text() {
        warn!("invalid client window id message: {client_window_id:?}");
        return;
    }
    let client_window_id = client_window_id.into_text().unwrap().to_string();
    let client_key = client_key_message.into_text().unwrap().to_string();
    let mut client_bus_tree_mtx = match bus::CLIENT_BUS_TREE.lock() {
        Ok(bus) => bus,
        Err(e) => {
            error!("failed to obtain lock: {e}");
            return;
        }
    };
    #[cfg(debug_assertions)]
    if client_addr.is_loopback()
        && client_key == "0"
        && !client_bus_tree_mtx.contains_key(&(client_addr, "0".to_string()))
    {
        client_bus_tree_mtx.insert((client_addr, "0".to_string()), ClientBus::default());
        info!("accepting debug peer: {}", client_addr);
    }
    let client_bus = match client_bus_tree_mtx.get_mut(&(client_addr, client_key.clone())) {
        Some(client_bus) => client_bus,
        None => {
            drop(client_bus_tree_mtx);
            warn!(
                "rejecting unknown peer due to bad client key: {} ({})",
                client_addr, client_key
            );
            return;
        }
    };
    client_bus
        .window_socket
        .insert(client_window_id.clone(), client);
    client_bus.send_window_data(client_window_id).ok();
    drop(client_bus_tree_mtx);
    info!("accepted peer: {} {}", client_addr, client_key);
}

fn server_loop(server: TcpListener) {
    debug!("Server loop start");
    while match SERVER_KA.lock() {
        Ok(ka) => ka.load(std::sync::atomic::Ordering::Relaxed),
        Err(e) => {
            error!("Server loop abort: {e}");
            false
        }
    } {
        let (client_socket, client_addr) = match server.accept() {
            Ok((stream, addr)) => (
                stream,
                match addr.ip() {
                    IpAddr::V4(v4) => v4,
                    IpAddr::V6(_) => {
                        warn!("client rejected: IPv6 not supported");
                        continue;
                    }
                },
            ),
            Err(e) => {
                sleep(Duration::from_millis(250));
                if e.kind() == ErrorKind::WouldBlock {
                    continue;
                }
                warn!("Server loop error: {e}");
                continue;
            }
        };
        debug!("received peer stream: {}", client_addr);
        spawn(move || accept_client(client_socket, client_addr));
    }
    debug!("Server loop finished");
}

static SERVER_KA: Mutex<AtomicBool> = Mutex::new(AtomicBool::new(false));

#[allow(unused)]
fn main() {
    init_logger("bbdes_test.log".to_string()).unwrap();

    let mut websocket = tungstenite::connect("ws://127.0.0.1:3344").unwrap().0;
    info!("WebSocket opened");
    websocket.send(Message::text("0")).unwrap();
    websocket.send(Message::binary(vec![0, 0])).unwrap();
    websocket.flush().unwrap();
    info!("{}", websocket.read().unwrap().into_text().unwrap());
    info!("{}", websocket.read().unwrap().into_text().unwrap());
}
