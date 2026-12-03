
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

    pub fn register(&self, client: ClientState) -> Result<(), String>{
        let mut clients = self.clients.lock().map_err(|err| {
            format!("ClientManager: failed to register client: {}", err)
        })?;

        clients.insert(client.id, client);

        Ok(())
    }

    pub fn update(&self, client: &ClientState) -> Result<(), String> {
        let mut clients = self.clients.lock().map_err(|err| {
            format!("ClientManager: failed to update client: {}", err)
        })?;

        clients.insert(client.id, client.clone());

        Ok(())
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

    pub fn remove(&self, client_id: u64) -> Result<(), String> {
        let mut clients = self.clients.lock().map_err(|err| {
            format!("ClientManager: failed to remove client: {}", err)
        })?;

        clients.remove(&client_id);

        Ok(())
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
        match self.manager.remove(self.client_id) {
            Ok(()) => {
                println!("Client {} removed from registry", self.client_id);
            }
            Err(err) => {
                eprintln!("Client cleanup failed: {}", err);
            }
        }
    }
}
