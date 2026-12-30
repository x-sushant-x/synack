use std::net::TcpStream;

pub enum SocketSide {
    Client,
    Backend,
}

pub struct SocketInfo {
    connection_id: usize,
    side: SocketSide,
}

pub struct Connection {
    pub client: TcpStream,
    pub backend: TcpStream,

    // Data received from client waiting
    // to be sent to backend.
    pub client_to_backend: Vec<u8>,

    // Data received from backend waiting
    // to be sent to client.
    pub backend_to_client: Vec<u8>,

    pub client_eof: bool,
    pub backend_eof: bool,
}
