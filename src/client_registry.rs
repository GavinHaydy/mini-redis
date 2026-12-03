
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::command::ClientState;

#[derive(Clone)]
pub struct ClientManager {
    clients: Arc<Mutex<HashMap<u64, ClientState>>>,
}

impl ClientManager {
    pub fn new() -> Self {
        Self {
            clients: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn register(&self, client: ClientState) {
        match self.clients.lock() {
            Ok(mut clients) => {
                clients.insert(client.id, client);
            }
            Err(err) => {
                eprintln!("ClientManager: failed to register client: {err}");
            }
        }
    }

    pub fn update(&self, client: &ClientState) {
        match self.clients.lock() {
            Ok(mut clients) => {
                clients.insert(client.id, client.clone());
            }
            Err(err) => {
                eprintln!("ClientManager: failed to update client: {err}");
            }
        }
    }

    pub fn snapshot(&self) -> Result<HashMap<u64, ClientState>, String> {
        match self.clients.lock() {
            Ok(clients) => Ok(clients.clone()),
            Err(err) => Err(format!(
                "ClientManager: failed to get snapshot: {}",
                err
            ))
        }
    }

    pub fn remove(&self, client_id: u64) {
        match self.clients.lock() {
            Ok(mut clients) => {
                clients.remove(&client_id);
            }
            Err(err) => {
                eprintln!("ClientManager: failed to remove client: {err}");
            }
        }
    }

    pub fn snapshot_with_updated(
        &self,
        client: &ClientState,
    ) -> Result<HashMap<u64, ClientState>, String> {
        let mut clients = self.clients.lock().map_err(|err| {
            format!("ClientManager: failed to update snapshot: {}", err)
        })?;

        clients.insert(client.id, client.clone());
        Ok(clients.clone())
    }
}

pub struct ClientCleanup {
    client_id: u64,
    manager: ClientManager,
}

impl ClientCleanup {
    pub fn new(client_id: u64, manager: ClientManager) -> Self {
        Self {
            client_id,
            manager,
        }
    }
}

impl Drop for ClientCleanup {
    fn drop(&mut self) {
        self.manager.remove(self.client_id);
        println!("Client {} cleanup completed", self.client_id);
    }
}
