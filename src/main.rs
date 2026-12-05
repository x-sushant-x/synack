use std::{
    io::{Error, Read, Write},
    net::{TcpListener, TcpStream},
};

fn main() -> std::io::Result<()> {
    let ln = TcpListener::bind("127.0.0.1:7878")?;
    println!("Server port :7878");

    for stream in ln.incoming() {
        match stream {
            Ok(stream) => {
                println!("New Connection: {}", stream.peer_addr()?);
                handle_client(stream);
            }
            Err(e) => {
                println!("Connection Failed: {}", e)
            }
        }
    }

    Ok(())
}

fn handle_client(mut stream: TcpStream) {
    let mut buf = [0; 1024];

    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                println!("Connection Closed!");
                break;
            }
            Ok(total_bytes) => {
                let resp = forward_to_backend(&buf, total_bytes);

                match resp {
                    Ok(resp) => {
                        if let Err(e) = stream.write_all(&resp.as_slice()) {
                            println!("Failed to write to client: {}", e);
                            break;
                        }
                    }
                    Err(e) => {
                        println!("Failed to connect to backend: {}", e);
                        break;
                    }
                }
            }
            Err(e) => {
                println!("Failed to read from connection: {}", e);
                break;
            }
        }
    }
}

fn forward_to_backend(buf: &[u8], total_bytes: usize) -> Result<Vec<u8>, Error> {
    let mut conn = TcpStream::connect("127.0.0.1:8080")?;
    conn.write_all(&buf[..total_bytes])?;

    let mut resp_buf = [0; 1024];
    let bytes = conn.read(&mut resp_buf)?;

    Ok(resp_buf[..bytes].to_vec())
}
