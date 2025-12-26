//try to receive packet from src
//if received packet
//check if there is communition with src
//if there is
//send packet to thread
//else
//create thread
//send packet to thread
//for each thread
//check if thread wants to send packet
//if it wants
//send
use clap::Parser;
use once_cell::sync::OnceCell;
use rand::prelude::*;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    net::{SocketAddr, UdpSocket},
    path::{Path, PathBuf},
    sync::{mpsc, Arc},
    thread,
    time::Duration,
};

const TRANSMISSION_RATE: u64 = 100;
const BUF_SIZE: usize = 1000;
const PORT: u32 = 2024;
static LOSSY: OnceCell<Arc<bool>> = OnceCell::new();

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    lossy: bool,
}

struct Communication {
    receiver: mpsc::Receiver<Vec<u8>>,
    sender: mpsc::Sender<Vec<u8>>,
}

impl Communication {
    fn handle_packet(&mut self, data: &[u8]) {
        self.sender.send(data.to_owned()).unwrap();
    }
}

fn parse_get_request(request: &[u8]) -> Result<PathBuf, ()> {
    let request = match std::str::from_utf8(request) {
        Ok(s) => s,
        Err(_) => {
            return Err(());
        }
    };
    if !request.starts_with("GET /") {
        return Err(());
    }
    let file = &request[5..];
    if file.contains('/') || !Path::new(file).exists() {
        return Err(());
    }
    let contents = match std::fs::read(file) {
        Ok(vec) => vec,
        Err(_) => {
            return Err(());
        }
    };
    if contents.len() / (BUF_SIZE - 36) > (1 << 31) {
        return Err(());
    }
    Ok(PathBuf::from(file))
}
fn parse_missing_request(request: &[u8]) -> Result<Vec<usize>, ()> {
    let request = match std::str::from_utf8(request) {
        Ok(s) => s,
        Err(_) => {
            return Err(());
        }
    };
    if !request.starts_with("MISSING ") {
        return Err(());
    }
    let missing_packets: Vec<usize> = request[8..]
        .split(", ")
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.parse().unwrap_or(0))
        .collect();
    Ok(missing_packets)
}

fn build_datagrams(contents: Vec<u8>) -> Vec<Vec<u8>> {
    let mut datagrams = Vec::new();
    for i in 0..=(contents.len() / (BUF_SIZE - 36)) {
        let mut hasher = Sha256::new();
        let l = i * (BUF_SIZE - 36);
        let r = std::cmp::min(l + BUF_SIZE - 36, contents.len());
        let seq: [u8; 4] = (i as u32).to_ne_bytes();
        let mut datagram = contents[l..r].to_owned();
        datagram.extend_from_slice(&seq);
        hasher.update(&datagram);
        let result = hasher.finalize();
        datagram.extend_from_slice(&result);
        datagrams.push(datagram);
    }
    datagrams
}

fn handle_packet(buf: &[u8], src: SocketAddr, handlers: &mut HashMap<SocketAddr, Communication>) {
    match handlers.get_mut(&src) {
        Some(com) => {
            com.handle_packet(buf);
        }
        None => {
            let (tx_main, rx_main): (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Vec<u8>>) =
                mpsc::channel();
            let (tx_thread, rx_thread): (mpsc::Sender<Vec<u8>>, mpsc::Receiver<Vec<u8>>) =
                mpsc::channel();
            thread::spawn(move || {
                let mut transmitted = false;
                let mut datagrams = Vec::new();
                loop {
                    let data = rx_main.recv();
                    let data = data.unwrap();
                    if !transmitted {
                        match parse_get_request(&data) {
                            Ok(file) => {
                                let contents = std::fs::read(file).unwrap();
                                datagrams = build_datagrams(contents);
                                let packet_count = (datagrams.len() as u32).to_ne_bytes();
                                tx_thread.send(packet_count.to_vec()).unwrap();
                                for datagram in &datagrams {
                                    let mut rng = rand::thread_rng();
                                    let random = rng.gen_range(1..=10);
                                    let lossy = **LOSSY.get().unwrap();
                                    if lossy && random == 10 {
                                        continue;
                                    }
                                    tx_thread.send(datagram.clone()).unwrap();
                                }
                                let eot_packet = vec![0xFF; BUF_SIZE];
                                tx_thread.send(eot_packet).unwrap();
                                transmitted = true;
                                println!("Datagrams len: {}", datagrams.len());
                                continue;
                            }
                            Err(_) => {
                                tx_thread.send("error".as_bytes().to_vec()).unwrap();
                                continue;
                            }
                        }
                    } else {
                        if data == vec![0xFF; BUF_SIZE] {
                            println!("Transmission ok");
                            transmitted = false;
                            continue;
                        }
                        match parse_missing_request(&data) {
                            Ok(missing_packets) => {
                                println!("Missing {} packets", missing_packets.len());
                                println!("Datagrams len: {}", datagrams.len());
                                for missing in missing_packets {
                                    tx_thread.send(datagrams[missing].clone()).unwrap();
                                }
                            }
                            Err(_) => {
                                tx_thread.send("error".as_bytes().to_vec()).unwrap();
                            }
                        }
                    }
                }
            });
            let mut com = Communication {
                sender: tx_main,
                receiver: rx_thread,
            };
            com.handle_packet(buf);
            handlers.insert(src, com);
        }
    }
}

fn main() -> std::io::Result<()> {
    let args = Args::parse();
    LOSSY.set(Arc::new(args.lossy)).unwrap();
    let socket = UdpSocket::bind(format!("127.0.0.1:{}", PORT))?;
    socket.set_nonblocking(true).unwrap();
    let mut handlers = HashMap::new();
    loop {
        let mut buf = [0; BUF_SIZE];
        match socket.recv_from(&mut buf) {
            Ok((amt, src)) => {
                let buf = &mut buf[..amt];
                handle_packet(buf, src, &mut handlers);
            }
            Err(_) => {
                for (src, com) in &handlers {
                    if let Ok(data) = com.receiver.try_recv() {
                        socket.send_to(&data, src)?;
                        thread::sleep(Duration::from_millis(1000 / TRANSMISSION_RATE));
                    }
                }
            }
        }
    }
}
