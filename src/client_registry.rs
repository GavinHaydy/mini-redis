
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::command::ClientState;

type BoxedError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(u64);

impl ClientId {}

impl From<u64> for ClientId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl TryFrom<&str> for ClientId {
    type Error = std::num::ParseIntError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let id = value.parse::<u64>()?;
        Ok(Self(id))
    }
}

#[derive(Debug)]
pub enum ClientManagerError {
    Poisoned(BoxedError),
}

impl std::fmt::Display for ClientManagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientManagerError::Poisoned(err) => {
                write!(f, "ClientManager mutex is poisoned: {}", err)
            }
        }
    }
}

impl std::error::Error for ClientManagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ClientManagerError::Poisoned(err) => Some(err.as_ref()),
        }
    }
}

impl <T>From<std::sync::PoisonError<T>> for ClientManagerError {
    fn from(err: std::sync::PoisonError<T>) -> Self {
        let source = std::io::Error::other(err.to_string());

        ClientManagerError::Poisoned(Box::new(source))
    }
}

impl ClientManagerError {
    pub fn print_chain(&self) {
        eprintln!("Error: {}", self);

        let mut source = std::error::Error::source(self);

        while let Some(err) = source {
            eprintln!("Caused by: {}", err);
            source = err.source();
        }
    }
}

#[derive(Clone)]
pub struct ClientManager {
    clients: Arc<Mutex<HashMap<ClientId, ClientState>>>,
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
        let mut clients = self.clients.lock()?;

        clients.insert(client.id.into(), client);

        Ok(())
    }

    pub fn update(
        &self,
        client: &ClientState,
    ) -> Result<(), ClientManagerError> {
        let mut clients = self.clients.lock()?;

        clients.insert(client.id.into(), client.clone());

        Ok(())
    }
    

    pub fn remove(&self, client_id: ClientId) -> Result<(), ClientManagerError> {
        let mut clients = self.clients.lock()?;
        clients.remove(&client_id);
        Ok(())
    }

    pub fn snapshot_with_updated(
        &self,
        client: &ClientState,
    ) -> Result<HashMap<ClientId, ClientState>, ClientManagerError> {
        let mut clients = self.clients.lock()?;

        clients.insert(client.id.into(), client.clone());

        Ok(clients.clone())
    }
}




pub struct ClientCleanup {
    client_id: ClientId,
    manager: ClientManager,
}

impl ClientCleanup {
    pub fn new(client_id: ClientId, manager: ClientManager) -> Self {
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
                println!("Client {:?} removed from registry", self.client_id);
            }
            Err(err) => {
                eprintln!("Client cleanup failed:");
                err.print_chain();
            }
        }
    }
}
