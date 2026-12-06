use serde::Deserialize;
use std::fs;
use std::io;
use std::net::*;
use std::thread;
use std::thread::JoinHandle;

#[derive(Clone, Deserialize)]
struct ProxyConfig {
    local_port: u16,
    remote_host: String,
    remote_port: u16,
}

const CONFIG_PATH: &str = "proxies.json";

fn load_config() -> Result<Vec<ProxyConfig>, String> {
    let text = fs::read_to_string(CONFIG_PATH)
        .map_err(|e| format!("Failed to read {}: {}", CONFIG_PATH, e))?;
    serde_json::from_str(&text).map_err(|e| format!("Failed to parse {}: {}", CONFIG_PATH, e))
}

fn swap_bytes(client_write: &mut TcpStream, remote_read: &mut TcpStream) -> io::Result<()> {
    // Write client data to remote, asynchrously
    let mut client_read = client_write.try_clone()?;
    let mut remote_write = remote_read.try_clone()?;
    thread::spawn(move || {
        let _ = io::copy(&mut client_read, &mut remote_write);
        let _ = remote_write.shutdown(Shutdown::Write);
    });

    let _ = io::copy(remote_read, client_write);
    Ok(())
}

fn listen_on_interface(config: &ProxyConfig) {
    // Listen on the local port
    let listener = match TcpListener::bind(format!("0.0.0.0:{}", config.local_port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Failed to listen on port {}: {}", config.local_port, e);
            return;
        }
    };

    loop {
        let (mut client_stream, client_addr) = match listener.accept() {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("Failed to accept connection: {}", e);
                continue;
            }
        };

        let config = config.clone();
        thread::spawn(move || {
            // Forward to the remote host:port
            let mut remote_stream = match TcpStream::connect(format!(
                "{}:{}",
                config.remote_host, config.remote_port
            )) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!(
                        "Failed to connect to {}:{}: {}",
                        config.remote_host, config.remote_port, e
                    );
                    return;
                }
            };

            println!(
                "Connecting {}:{} to {}:{}",
                client_addr.ip(),
                client_addr.port(),
                config.remote_host,
                config.remote_port
            );

            if let Err(e) = swap_bytes(&mut client_stream, &mut remote_stream) {
                eprintln!("Error proxying {}: {}", client_addr, e);
            }
        });
    }
}

fn create_threads(config: Vec<ProxyConfig>) -> Vec<JoinHandle<()>> {
    let threads = config
        .clone()
        .iter()
        .map(|c| {
            let c = c.clone();
            let thr = thread::spawn(move || {
                listen_on_interface(&c);
            });

            thr
        })
        .collect();

    threads
}

fn main() -> Result<(), String> {
    let config = load_config()?;

    let joins = create_threads(config);

    for j in joins {
        let _ = j
            .join()
            .map_err(|e| format!("Listener thread failed: {:?}", e))?;
    }

    Ok(())
}
