use std::{
    io::{self, Error, copy},
    net::{Shutdown, TcpListener, TcpStream},
    thread::{self, JoinHandle},
};

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;
    println!("Reverse proxy listening on port 7878");

    for stream in listener.incoming() {
        match stream {
            Ok(client) => {
                println!("New connection: {}", client.peer_addr()?);

                if let Err(e) = handle_client(client) {
                    eprintln!("Connection error: {}", e);
                }
            }
            Err(e) => {
                eprintln!("Connection failed: {}", e);
            }
        }
    }

    Ok(())
}

fn handle_client(client: TcpStream) -> io::Result<()> {
    let backend = TcpStream::connect("127.0.0.1:8080")?;

    println!("Connected to backend");

    // Clone handles to allow independent read/write directions.
    let client_reader = client.try_clone()?;
    let backend_writer = backend.try_clone()?;

    let backend_reader = backend.try_clone()?;
    let client_writer = client.try_clone()?;

    // Client -> Backend
    let client_to_backend = client_to_backend(client_reader, backend_writer);

    // Backend -> Client
    let backend_to_client = backend_to_client(backend_reader, client_writer);

    client_to_backend
        .join()
        .map_err(|_| io::Error::other("Client forwarding thread panicked"))??;

    backend_to_client
        .join()
        .map_err(|_| io::Error::other("Backend forwarding thread panicked"))??;

    println!("Connection completed");

    Ok(())
}

fn client_to_backend(
    mut client_reader: TcpStream,
    mut backend_writer: TcpStream,
) -> JoinHandle<Result<(), Error>> {
    thread::spawn(move || -> Result<(), io::Error> {
        let result = copy(&mut client_reader, &mut backend_writer);

        let _ = backend_writer.shutdown(Shutdown::Write);

        result.map(|bytes| {
            println!("Client -> Backend: {}", bytes);
        })
    })
}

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
