use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

fn main() -> std::io::Result<()> {
    let ln = TcpListener::bind("127.0.0.1:8080")?;
    println!("Demo Server running on port: 8080");

    for stream in ln.incoming() {
        match stream {
            Ok(stream) => {
                println!("New Connection: {}", stream.peer_addr()?);
                handle(stream);
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    Ok(())
}

fn handle(mut stream: TcpStream) {
    let mut buf = [0; 1024];

    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                println!("Connection Closed!");
                break;
            }
            Ok(total_bytes) => {
                let data = String::from_utf8_lossy(&buf[..total_bytes]).into_owned();
                println!("Received: {:}", data);

                if let Err(e) = stream.write_all("Response From Demo Server".as_bytes()) {
                    println!("Failed to write to client: {}", e);
                    break;
                }
            }
            Err(e) => {
                println!("Failed to read from connection: {}", e);
                break;
            }
        }
    }
}
