use std::{
    io::{self, Error, ErrorKind, copy},
    mem::zeroed,
    net::{Shutdown, TcpListener, TcpStream},
    os::fd::AsRawFd,
    ptr,
    thread::{self, JoinHandle},
};

use libc::{EV_ADD, EV_ENABLE, EVFILT_READ, kevent, kqueue};

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;

    let kq = unsafe { kqueue() };
    if kq == -1 {
        panic!("unable to create kqueue: {}", io::Error::last_os_error())
    }

    let socket_fd = listener.as_raw_fd();

    let mut change: kevent = unsafe { zeroed() };
    change.ident = socket_fd as _; // Object (FD) we want to monitor
    change.filter = EVFILT_READ; // Type of event we are interested in.
    change.flags = EV_ADD | EV_ENABLE; // Flags to add event registration and enable event notifications.

    /*
     * 1. kq -> Kqueue to operate on.
     * 2. &change -> Pointer to our event registration struct.
     * 3. 1 -> Number of events we are submitting.
     * 4. ptr::null_mut() -> This is where returned events would be written. Not needed.
     * 5. 0 -> Max no. of returned events. We don't want events right now. We are just registering.
     * 6. ptr:null() -> Timeout. No timeout supplied for now.
     */
    let result = unsafe { kevent(kq, &change, 1, ptr::null_mut(), 0, ptr::null()) };
    if result == -1 {
        panic!(
            "unable to create result variable: {}",
            io::Error::last_os_error()
        )
    }

    println!("Reverse proxy listening on port 7878");

    let mut events: [kevent; 1024] = unsafe { zeroed() };

    loop {
        let n = unsafe {
            kevent(
                kq,
                ptr::null(),
                0,
                events.as_mut_ptr(),
                events.len() as _,
                ptr::null(),
            )
        };

        if n == -1 {
            let err = io::Error::last_os_error();
            if err.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }

        for event in &events[..n as usize] {
            let event_fd = event.ident as i32;

            if event_fd == socket_fd {
                let (stream, addr) = listener.accept()?;
                println!("New Connection: {addr}");
                drop(stream);
            }
        }
    }

    // for stream in listener.incoming() {
    //     match stream {
    //         Ok(client) => {
    //             thread::spawn(move || {
    //                 if let Err(e) = handle_client(client) {
    //                     eprintln!("Connection error: {}", e);
    //                 }
    //             });
    //         }
    //         Err(e) => {
    //             eprintln!("Connection failed: {}", e);
    //         }
    //     }
    // }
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
