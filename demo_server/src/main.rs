use std::{
    io::{self, Read, Write},
    net::{TcpListener, TcpStream},
    thread,
};

fn main() -> std::io::Result<()> {
    let ln = TcpListener::bind("127.0.0.1:8080")?;
    println!("Demo Server running on port: 8080");

    for stream in ln.incoming() {
        match stream {
            Ok(stream) => {
                thread::spawn(|| {
                    if let Err(e) = handle(stream) {
                        eprintln!("Connection error: {}", e);
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    Ok(())
}

fn handle(mut stream: TcpStream) -> io::Result<()> {
    println!("New Connection: {}", stream.peer_addr()?);

    let mut buf = [0; 1024];
    let mut received = Vec::new();

    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                println!("EOF Received!");
                break;
            }
            Ok(total_bytes) => {
                received.extend_from_slice(&buf[..total_bytes]);
            }
            Err(e) => {
                println!("Failed to read from connection: {}", e);
                break;
            }
        }
    }

    println!("Received: {}", String::from_utf8_lossy(&received));
    if let Err(e) = stream.write_all(b"Response From Client") {
        println!("Failed to write to client: {}", e);
    }

    Ok(())
}
