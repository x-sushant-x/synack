use std::{
    io::{self, copy},
    net::{Shutdown, TcpListener, TcpStream},
    thread,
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
    let mut client_reader = client.try_clone()?;
    let mut backend_writer = backend.try_clone()?;

    let mut backend_reader = backend.try_clone()?;
    let mut client_writer = client.try_clone()?;

    // Client -> Backend
    let client_to_backend = thread::spawn(move || -> io::Result<()> {
        let result = copy(&mut client_reader, &mut backend_writer);

        // Propagate client's write-side shutdown to backend.
        let _ = backend_writer.shutdown(Shutdown::Write);

        result.map(|bytes| {
            println!("Client -> Backend: {} bytes", bytes);
        })
    });

    // Backend -> Client
    let backend_to_client = thread::spawn(move || -> io::Result<()> {
        let result = copy(&mut backend_reader, &mut client_writer);

        // Propagate backend's write-side shutdown to client.
        let _ = client_writer.shutdown(Shutdown::Write);

        result.map(|bytes| {
            println!("Backend -> Client: {} bytes", bytes);
        })
    });

    client_to_backend
        .join()
        .map_err(|_| io::Error::other("Client forwarding thread panicked"))??;

    backend_to_client
        .join()
        .map_err(|_| io::Error::other("Backend forwarding thread panicked"))??;

    println!("Connection completed");

    Ok(())
}

// fn forward_to_backend(buf: &[u8], total_bytes: usize) -> Result<Vec<u8>, Error> {
//     let mut conn = TcpStream::connect("127.0.0.1:8080")?;
//     conn.write_all(&buf[..total_bytes])?;
//
//     let mut resp_buf = [0; 1024];
//     let bytes = conn.read(&mut resp_buf)?;
//
//     Ok(resp_buf[..bytes].to_vec())
// }
