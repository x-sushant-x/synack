/*
 * TODO - Add OS Level Event Pooling
 */

use std::{
    collections::{HashMap, VecDeque},
    io::{self, Error, copy},
    net::Shutdown,
    thread::{self, JoinHandle},
};

use mio::{
    Events, Interest, Poll, Token,
    net::{TcpListener, TcpStream},
};

const LISTENER: Token = Token(0);
const BUFFER_SIZE: usize = 16 * 1024;

struct Connection {
    client: TcpStream,
    backend: TcpStream,
    client_to_backend: VecDeque<u8>,
    backend_to_client: VecDeque<u8>,
    client_eof: bool,
    backend_eof: bool,
    backend_connecting: bool,
}

fn main() -> io::Result<()> {
    let poll = Poll::new()?;
    let events = Events::with_capacity(1024);

    let mut listener = TcpListener::bind("127.0.0.1:7878".parse().unwrap())?;
    println!("Reverse proxy listening on port 7878");

    poll.registry()
        .register(&mut listener, LISTENER, Interest::READABLE)?;

    let connections: HashMap<usize, Connection> = HashMap::new();

    for stream in listener.incoming() {
        match stream {
            Ok(client) => {
                thread::spawn(move || {
                    if let Err(e) = handle_client(client) {
                        eprintln!("Connection error: {}", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }

    Ok(())
}

fn handle_client(client: TcpStream) -> io::Result<()> {
    println!("New connection: {}", client.peer_addr()?);

    let backend = TcpStream::connect("127.0.0.1:8080")?;

    println!("Connected to backend");

    // Clone handles to allow independent read/write directions.
    // try_clone() create multiple handles of same underlying socket.
    // Any action on any handler will affect underlying socket.
    let mut client_reader = client.try_clone()?;
    let mut backend_writer = backend.try_clone()?;

    let backend_reader = backend.try_clone()?;
    let client_writer = client.try_clone()?;

    // Client -> Backend
    // let client_to_backend = client_to_backend(client_reader, backend_writer);

    // copy keeps reading from client and writing to the backend
    // until EOF is encountered.
    let _ = copy(&mut client_reader, &mut backend_writer);

    // Backend does not know when the client has finished sending data.
    // Shutdown is required to tell receiving side that no more data will be sent.
    // It tells OS "I've finished sending data through this conncection and don't send anything else"
    // At TCP level a FIN packet will be sent.
    // Backend will receive EOF if it try to read.
    // This will not close entire TCP connection. Just writing will be closed.
    // Backend can still send data.
    // This is called TCP Half Close.
    let _ = backend_writer.shutdown(Shutdown::Write);

    // result.map(|bytes| {
    //     println!("Client -> Backend: {} bytes", bytes);
    // });

    // Backend -> Client
    let backend_to_client = backend_to_client(backend_reader, client_writer);

    // client_to_backend
    //     .join()
    //     .map_err(|_| io::Error::other("Client forwarding thread panicked"))??;

    backend_to_client
        .join()
        .map_err(|_| io::Error::other("Backend forwarding thread panicked"))??;

    println!("Connection completed");

    Ok(())
}

#[allow(unused)]
fn client_to_backend(
    mut client_reader: TcpStream,
    mut backend_writer: TcpStream,
) -> JoinHandle<Result<(), Error>> {
    thread::spawn(move || -> Result<(), io::Error> {
        // copy keeps reading from client and writing to the backend
        // until EOF is encountered.
        let result = copy(&mut client_reader, &mut backend_writer);

        // Backend does not know when the client has finished sending data.
        // Shutdown is required to tell receiving side that no more data will be sent.
        // It tells OS "I've finished sending data through this conncection and don't send anything else"
        // At TCP level a FIN packet will be sent.
        // Backend will receive EOF if it try to read.
        // This will not close entire TCP connection. Just writing will be closed.
        // Backend can still send data.
        // This is called TCP Half Close.
        let _ = backend_writer.shutdown(Shutdown::Write);

        result.map(|bytes| {
            println!("Client -> Backend: {} bytes", bytes);
        })
    })
}

// Same TCP Half Close mechanism is used.
// When backend stops finishes sending data notify the client that
// no more data is comming.
fn backend_to_client(
    mut backend_reader: TcpStream,
    mut client_writer: TcpStream,
) -> JoinHandle<Result<(), Error>> {
    thread::spawn(move || -> Result<(), io::Error> {
        let result = copy(&mut backend_reader, &mut client_writer);

        // Propagate backend's write-side shutdown to client.
        let _ = client_writer.shutdown(Shutdown::Write);

        result.map(|bytes| {
            println!("Backend -> Client: {} bytes", bytes);
        })
    })
}
