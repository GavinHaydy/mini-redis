
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::command::ClientState;

#[derive(Debug)]
pub enum ClientManagerError {
    Poisoned,
}

impl std::fmt::Display for ClientManagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientManagerError::Poisoned => {
                write!(f, "ClientManager mutex is poisoned")
            }
        }
    }
}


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

    pub fn register(
        &self,
        client: ClientState,
    ) -> Result<(), ClientManagerError> {
        let mut clients = self.clients.lock().map_err(|_| {
            ClientManagerError::Poisoned
        })?;

        clients.insert(client.id, client);

        Ok(())
    }

    pub fn update(
        &self,
        client: &ClientState,
    ) -> Result<(), ClientManagerError> {
        let mut clients = self.clients.lock().map_err(|_| {
            ClientManagerError::Poisoned
        })?;

        clients.insert(client.id, client.clone());

        Ok(())
    }
    

    pub fn remove(
        &self,
        client_id: u64,
    ) -> Result<(), ClientManagerError> {
        let mut clients = self.clients.lock().map_err(|_| {
            ClientManagerError::Poisoned
        })?;

        clients.remove(&client_id);

        Ok(())
    }

    pub fn snapshot_with_updated(
        &self,
        client: &ClientState,
    ) -> Result<HashMap<u64, ClientState>, ClientManagerError> {
        let mut clients = self.clients.lock().map_err(|_| {
            ClientManagerError::Poisoned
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
