mod store;
mod resp;
mod command;
mod client_registry;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread::{sleep, spawn};
use std::time::{Duration, Instant};
use crate::client_registry::{ClientCleanup, ClientId, ClientManager};
use crate::resp::RespValue;
use crate::store::cleanup_expired;


fn write_response(
    stream: &mut TcpStream,
    response: &RespValue,
) -> Result<(), String> {
    let output = resp::encode(response);

    stream
    .write_all(&output)
    .map_err(|e| format!("write error: {}", e))
}

fn read_from_client(
    stream: &mut TcpStream,
    buffer: &mut [u8],
    input: &mut Vec<u8>,
) -> std::io::Result<usize> {
    let n = stream.read(buffer)?;

    if n > 0 {
        input.extend_from_slice(&buffer[..n]);
    }

    Ok(n)
}

fn parse_client_command(
    input: &mut Vec<u8>,
) -> Result<Option<Vec<RespValue>>, String> {
    match resp::parse_array(input) {
        Ok(Some((command, consumed))) => {
            input.drain(..consumed);
            Ok(Some(command))
        }
        Ok(None) => Ok(None),
        Err(e) => Err(e),
    }
}

fn parse_redis_command(
    values: Vec<RespValue>,
) -> Result<command::Command, String> {
    command::Command::parse(values)
}

fn execute_command(
    command: command::Command,
    db: &Arc<Mutex<Vec<store::Db>>>,
    client_state: &mut command::ClientState,
    clients: &ClientManager,
) -> RespValue {
    let need_clients = matches!(
        &command,
        command::Command::ClientList
    );

    let clients_snapshot = if need_clients {
        match clients.snapshot_with_updated(client_state) {
            Ok(snapshot) => Some(snapshot),
            Err(err) => {
                return RespValue::Error(format!("ERR {}", err));
            }
        }
    } else {
        None
    };


    let response = {
        match db.lock(){
            Ok(mut databases) => {
                let Some(db) = databases.get_mut(client_state.db_index) else {
                    return RespValue::Error("ERR DB index is out of range".to_string());
                };
                match command.execute(
                    db,
                    client_state,
                    clients_snapshot.as_ref(),
                ){
                    Ok(response) => response,
                    Err(e) => RespValue::Error(e),
                }
            }
            Err(err) => {
                eprintln!("Database mutex poisoned: {err}");

                RespValue::Error(
                    "Err database is unavailable (mutex poisoned)".to_string()
                )
            }
        }
    };


    if let Err(err) = clients.update(client_state) {
        eprintln!("Failed to update client state: {}", err);
    }

    response
}

fn handle_client(
    mut stream: TcpStream,
    db: Arc<Mutex<Vec<store::Db>>>,
    clients: ClientManager,
) {
    let mut client_state = command::ClientState::new();

    client_state.addr  =  stream.peer_addr().ok().map(|addr| addr.to_string());
    client_state.laddr = stream.local_addr().ok().map(|addr| addr.to_string());


    let client_id = client_state.id;

    if let Err(err) = clients.register(client_state.clone()) {
        eprintln!("Failed to register client: {:?}", err);
        return;
    }

    let _cleanup = ClientCleanup::new(
        ClientId::from(client_id),
        clients.clone(),
        );
    
    let mut buffer = [0; 1024];
    let mut input = Vec::new();

    loop {
        match read_from_client(
            &mut stream,
            &mut buffer,
            &mut input
        ) {
            Ok(0) => break,
            Ok(_) => {},
            Err(e) => {
                println!("read error: {}", e);
                break;
            }
        };

        loop {
            match parse_client_command(&mut input) {
                Ok(Some(command)) => {
                    client_state.last_active_at = Instant::now();

                    let command = match parse_redis_command(command) {
                        Ok(command) => command,
                        Err(error) => {
                            let response = RespValue::Error(error);
                            let _ = write_response(&mut stream, &response);
                            continue;
                        }
                    };


                    let response = execute_command(
                        command,
                        &db,
                        &mut client_state,
                        &clients,
                    );

                    if let Err(e) = write_response(&mut stream, &response) {
                        println!("{}", e);
                        return;
                    }
                }

                Ok(None) => break,

                Err(e) => {
                    let response = RespValue::Error(e);

                    let _ = write_response(&mut stream, &response);

                    return;
                }
            }
        }
    }
    
    println!("Client disconnected");

}

fn main() {
    let host = std::env::var("MINI_REDIS_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("MINI_REDIS_PORT").unwrap_or_else(|_| "6379".to_string());
    let address = format!("{host}:{port}");
    let listener = TcpListener::bind(&address)
        .unwrap_or_else(|error| panic!("failed to bind {address}: {error}"));

    let db = Arc::new(Mutex::new(
        (0..8).map(|_| store::Db::new()).collect::<Vec<_>>(),
    ));
    let clients = ClientManager::new();

    // clean expired keys
    let cleanup_db = Arc::clone(&db);
    spawn(move || {
        loop {
            sleep(Duration::from_secs(1));

            let remove = {
                let mut db = match cleanup_db.lock() {
                    Ok(db) => db,
                    Err(err) => {
                        eprintln!("Cleanup thread: failed to lock DB: {err}");
                        break ;
                    }
                };
                db.iter_mut().map(cleanup_expired).sum::<usize>()
            };
            if remove > 0 {
                println!("Cleaned up {}  expired keys", remove);
            }
        }
    });

    println!("Mini Redis listening on {address}");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("Client connected: {:?}", stream.peer_addr());

                let db = Arc::clone(&db);
                let clients =clients.clone();

                spawn(move || {
                    handle_client(stream, db, clients);
                });
            }
            Err(e) => {
                println!("connection error: {}", e);
            }
        }
    }
}
