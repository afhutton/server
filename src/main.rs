use std::collections::HashMap;
use std::io::{BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

const PORT: u16 = 3500;
const MAX_LINE_BYTES: usize = 8192;
const MAX_NAME_CHARS: usize = 16;
const MAX_MESSAGE_CHARS: usize = 1000;

// Everyone in the room: username -> that user's connection.
// The Mutex makes sure only one thread changes or uses it at a time.
type Clients = Arc<Mutex<HashMap<String, TcpStream>>>;

// What happened when we tried to read one line from a client
enum ReadResult {
    Line(Vec<u8>), // a full line (without the \r\n at the end)
    TooLong,       // 8192 bytes arrived with no \r\n
    Closed,        // the client disconnected
}

fn main() {
    let listener = TcpListener::bind(format!("0.0.0.0:{}", PORT)).expect("Could not start server");
    println!("Server listening on port {}", PORT);

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let clients = Arc::clone(&clients);
                // Each client gets its own thread
                thread::spawn(move || {
                    handle_client(stream, clients);
                });
            }
            Err(e) => println!("Connection failed: {}", e),
        }
    }
}

fn handle_client(stream: TcpStream, clients: Clients) {
    let address = match stream.peer_addr() {
        Ok(a) => a,
        Err(_) => return,
    };
    println!("New connection from {}", address);

    // One copy of the connection for writing, one for reading
    let mut writer = match stream.try_clone() {
        Ok(w) => w,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);

    // The username this connection joined with (None = not in the room)
    let mut my_name: Option<String> = None;

    loop {
        match read_line(&mut reader) {
            ReadResult::Line(bytes) => {
                println!("{} sent: {:?}", address, String::from_utf8_lossy(&bytes));
                let keep_going = handle_line(bytes, &mut writer, &mut my_name, &clients, address);
                if !keep_going {
                    break;
                }
            }
            ReadResult::TooLong => {
                println!("{} sent a line over {} bytes, closing", address, MAX_LINE_BYTES);
                break;
            }
            ReadResult::Closed => break,
        }
    }

    // If they were still in the room (no EXIT), remove them and send LEFT
    if let Some(name) = my_name {
        let mut clients = clients.lock().unwrap();
        remove_user(&mut clients, &name);
    }

    let _ = writer.shutdown(Shutdown::Both);
    println!("{} disconnected", address);
}

// Read bytes until we see \r\n. A bare \n does not end the line.
fn read_line(reader: &mut BufReader<TcpStream>) -> ReadResult {
    let mut line: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];

    loop {
        match reader.read(&mut byte) {
            Ok(0) => return ReadResult::Closed,
            Ok(_) => {
                line.push(byte[0]);
                if line.ends_with(b"\r\n") {
                    line.truncate(line.len() - 2); // remove the \r\n
                    return ReadResult::Line(line);
                }
                if line.len() >= MAX_LINE_BYTES {
                    return ReadResult::TooLong;
                }
            }
            Err(_) => return ReadResult::Closed,
        }
    }
}

// Handle one line from a client. Returns false if the connection should close.
fn handle_line(
    bytes: Vec<u8>,
    writer: &mut TcpStream,
    my_name: &mut Option<String>,
    clients: &Clients,
    address: SocketAddr,
) -> bool {
    // Lock the room while we handle this command, so membership
    // changes are atomic and lines written to a connection don't mix
    let mut clients = clients.lock().unwrap();

    // Not valid UTF-8 -> 500
    let text = match String::from_utf8(bytes) {
        Ok(t) => t,
        Err(_) => {
            send(writer, "500");
            return true;
        }
    };

    // Split into the command word and the argument after the first space
    let (command, argument) = match text.find(' ') {
        Some(i) => (&text[..i], Some(&text[i + 1..])),
        None => (&text[..], None),
    };

    match command {
        "JOIN" => join(writer, my_name, &mut clients, argument.unwrap_or("")),
        "PUBLIC" => public(writer, my_name, &mut clients, argument.unwrap_or("")),
        "PRIVATE" => private(writer, my_name, &mut clients, argument.unwrap_or("")),
        "EXIT" => {
            // The line must be exactly "EXIT"
            if argument.is_some() {
                send(writer, "500");
            } else {
                if let Some(name) = my_name.take() {
                    remove_user(&mut clients, &name);
                }
                send(writer, "200");
                println!("{} exited", address);
                return false;
            }
        }
        // Anything else (including JOINED and LEFT) is malformed
        _ => send(writer, "500"),
    }

    true
}

fn join(
    writer: &mut TcpStream,
    my_name: &mut Option<String>,
    clients: &mut HashMap<String, TcpStream>,
    username: &str,
) {
    // Already in the room -> 500
    if my_name.is_some() {
        send(writer, "500");
        return;
    }

    let length = username.chars().count();

    if length == 0 {
        send(writer, "104");
    } else if length > MAX_NAME_CHARS {
        send(writer, "102");
    } else if !is_valid_name(username) {
        send(writer, "103");
    } else if clients.contains_key(username) {
        send(writer, "101");
    } else {
        // Add them to the room
        let copy = match writer.try_clone() {
            Ok(c) => c,
            Err(_) => return,
        };
        clients.insert(username.to_string(), copy);
        *my_name = Some(username.to_string());

        send(writer, "100");

        // Tell everyone in the room, including the new user
        let announcement = format!("JOINED {}", username);
        for stream in clients.values_mut() {
            send(stream, &announcement);
        }

        println!("{} joined", username);
        print_members(clients);
    }
}

fn public(
    writer: &mut TcpStream,
    my_name: &Option<String>,
    clients: &mut HashMap<String, TcpStream>,
    message: &str,
) {
    // Must be in the room
    let sender = match my_name {
        Some(name) => name,
        None => {
            send(writer, "500");
            return;
        }
    };

    if has_newline(message) {
        send(writer, "500");
    } else if message.chars().count() > MAX_MESSAGE_CHARS {
        send(writer, "301");
    } else {
        send(writer, "300");

        // Send to everyone in the room, including the sender
        let line = format!("PUBLIC {} {}", sender, message);
        for stream in clients.values_mut() {
            send(stream, &line);
        }
    }
}

fn private(
    writer: &mut TcpStream,
    my_name: &Option<String>,
    clients: &mut HashMap<String, TcpStream>,
    argument: &str,
) {
    // Must be in the room
    let sender = match my_name {
        Some(name) => name,
        None => {
            send(writer, "500");
            return;
        }
    };

    // Recipient is everything up to the next space; the message is after it
    let (recipient, message) = match argument.find(' ') {
        Some(i) => (&argument[..i], &argument[i + 1..]),
        None => (argument, ""),
    };

    let recipient_length = recipient.chars().count();

    if recipient_length == 0 || recipient_length > MAX_NAME_CHARS || !is_valid_name(recipient) {
        send(writer, "403");
    } else if has_newline(message) {
        send(writer, "500");
    } else if message.chars().count() > MAX_MESSAGE_CHARS {
        send(writer, "402");
    } else if !clients.contains_key(recipient) {
        send(writer, "401");
    } else {
        send(writer, "400");

        let line = format!("PRIVATE {} {}", sender, message);
        if let Some(stream) = clients.get_mut(recipient) {
            send(stream, &line);
        }
    }
}

// Take a user out of the room and tell everyone left
fn remove_user(clients: &mut HashMap<String, TcpStream>, name: &str) {
    clients.remove(name);

    let announcement = format!("LEFT {}", name);
    for stream in clients.values_mut() {
        send(stream, &announcement);
    }

    println!("{} left", name);
    print_members(clients);
}

// Write one protocol line. If it fails we ignore it, because the
// protocol says one failed write doesn't affect anyone else.
fn send(stream: &mut TcpStream, line: &str) {
    let _ = stream.write_all(format!("{}\r\n", line).as_bytes());
}

// Only a-z, A-Z, and 0-9 are allowed
fn is_valid_name(name: &str) -> bool {
    name.chars().all(|c| c.is_ascii_alphanumeric())
}

fn has_newline(message: &str) -> bool {
    message.contains('\r') || message.contains('\n')
}

fn print_members(clients: &HashMap<String, TcpStream>) {
    let mut names: Vec<&String> = clients.keys().collect();
    names.sort();
    println!("Members: {:?}", names);
}