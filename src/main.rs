use std::{
    collections::HashMap,
    io::{self, Error, ErrorKind, copy},
    mem::zeroed,
    net::{Shutdown, TcpListener, TcpStream},
    os::fd::AsRawFd,
    ptr,
    thread::{self, JoinHandle},
};

mod types;

use libc::{EV_ADD, EV_ENABLE, EVFILT_READ, EVFILT_WRITE, kevent, kqueue};

use crate::types::{Connection, SocketInfo};

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7878")?;
    listener.set_nonblocking(true)?;

    let kq = unsafe { kqueue() };
    if kq == -1 {
        panic!("unable to create kqueue: {}", io::Error::last_os_error())
    }

    let listener_fd = listener.as_raw_fd() as usize;

    if let Err(e) = register_read(kq, listener_fd) {
        panic!("unable to register read events on listener: {e}")
    }

    println!("synack listening on port 7878");

    let mut connections: HashMap<usize, Connection> = HashMap::new();
    let mut socket_map: HashMap<usize, SocketInfo> = HashMap::new();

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
            let fd = event.ident;

            if fd == listener_fd {
                let (client, addr) = listener.accept()?;
                client.set_nonblocking(true)?;
                println!("New Connection: {addr}");

                if let Err(e) = register_read(kq, client.as_raw_fd() as _) {
                    println!("Error while registering read: {e}");
                    drop(client);
                }
            }
        }
    }
}

// register_read register a new fd to monitor for read events in kqueue.
fn register_read(kq: i32, fd: usize) -> io::Result<()> {
    let mut event: kevent = unsafe { zeroed() };
    event.ident = fd; // FD we want to monitor.
    event.filter = EVFILT_READ; // Type of event we are interested in. Read in this case.
    event.flags = EV_ADD | EV_ENABLE; // Flag for adding event registration and enabling events.

    /*
     * 1. Kqueue to operate on.
     * 2. Pointer to our event struct that need to be registered.
     * 3. Number of events we are submitting.
     * 4. This is where returned events would be written. Not needed.
     * 5. Max number of returned events. We don't want events right now. We are just registering.
     * 6. Timeout. No timeout supplied for now.
     */
    let result = unsafe { kevent(kq, &event, 1, ptr::null_mut(), 0, ptr::null()) };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }

    Ok(())
}

// register_write register a new fd to monitor for write events in kqueue.
fn register_write(kq: i32, fd: usize) -> io::Result<()> {
    let mut event: kevent = unsafe { zeroed() };
    event.ident = fd;
    event.filter = EVFILT_WRITE;
    event.flags = EV_ADD | EV_ENABLE;

    let result = unsafe { kevent(kq, &event, 1, ptr::null_mut(), 0, ptr::null()) };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }

    Ok(())
}

fn handle_client(client: TcpStream) -> io::Result<()> {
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
