use clap::Parser;
use sha2::{Digest, Sha256};
use show_image::{create_window, ImageInfo, ImageView};
use std::{collections::HashMap, fs, net::UdpSocket, time::Duration};

const BUF_SIZE: usize = 1000;
const SERVER_PORT: u32 = 2024;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    port: u32,

    #[arg(short, long)]
    file: String,
}

#[show_image::main]
fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let message = format!("GET /{}", args.file);
    let socket = UdpSocket::bind(format!("127.0.0.1:{}", args.port))?;
    socket.set_read_timeout(Some(Duration::from_millis(50)))?;
    socket.send_to(message.as_bytes(), format!("127.0.0.1:{SERVER_PORT}"))?;
    let mut count_buf = [0; BUF_SIZE];
    let (count_amnt, _) = match socket.recv_from(&mut count_buf) {
        Ok(v) => v,
        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
            println!("Timeout reached, no packets received.");
            return Ok(());
        }
        Err(e) => {
            println!("Error receiving packet: {:?}", e);
            return Ok(());
        }
    };
    if count_amnt > 4 {
        println!("Got error from server");
        return Ok(());
    }

    let total_packets = u32::from_ne_bytes(count_buf[..count_amnt].try_into().unwrap());
    println!("expecting {} packets", total_packets);
    let mut final_file;
    let mut datagrams = HashMap::new();
    loop {
        let mut buf = [0; BUF_SIZE];
        let (amnt, src) = match socket.recv_from(&mut buf) {
            Ok(v) => v,
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                println!("Timeout reached, no packets received.");
                let mut missing = Vec::new();
                let mut file: Vec<u8> = Vec::new();
                for i in 0..total_packets {
                    match datagrams.get(&i) {
                        Some(data) => file.extend(data),
                        None => missing.push(i),
                    }
                }
                final_file = file;
                println!("{} missing packets", missing.len());
                if missing.is_empty() {
                    break;
                }
                let mut message = "MISSING ".to_owned();
                for m in missing.iter().take(1000) {
                    message += &format!("{}, ", m);
                }
                socket.send_to(message.as_bytes(), format!("127.0.0.1:{SERVER_PORT}"))?;
                continue;
            }
            Err(e) => {
                println!("Error receiving packet: {:?}", e);
                return Ok(());
            }
        };
        let buf: Vec<u8> = buf[..amnt].to_owned();
        if buf == vec![0xFF; BUF_SIZE] {
            println!("End of transmission");
            let mut missing = Vec::new();
            let mut file: Vec<u8> = Vec::new();
            for i in 0..total_packets {
                match datagrams.get(&i) {
                    Some(data) => file.extend(data),
                    None => missing.push(i),
                }
            }
            final_file = file;
            println!("{} missing packets", missing.len());
            if missing.is_empty() {
                break;
            }
            let mut message = "MISSING ".to_owned();
            for m in missing.iter().take(1000) {
                message += &format!("{}, ", m);
            }
            socket.send_to(message.as_bytes(), format!("127.0.0.1:{SERVER_PORT}"))?;
        }
        let hash_start = amnt - 32;
        let seq_start = hash_start - 4;
        let data = &buf[..seq_start];

        let mut hasher = Sha256::new();
        hasher.update(&buf[..hash_start]);
        let result: [u8; 32] = hasher.finalize().into();
        let sha256 = &buf[hash_start..];
        let count = u32::from_ne_bytes(buf[seq_start..hash_start].try_into().unwrap());
        if result != *sha256 {
            println!("hash mismatch: {:x?}", &result[..]);
            continue;
        }
        datagrams.insert(count, data.to_owned());
        println!("got datagram {count} from {:?}", src);
    }
    let ok_packet = vec![0xFF; BUF_SIZE];
    socket.send_to(&ok_packet, format!("127.0.0.1:{SERVER_PORT}"))?;
    fs::write(format!("received_{}", args.file), final_file.clone()).unwrap();
    let img = image::load_from_memory(&final_file).unwrap();
    let rgb_img = img.to_rgb8();
    let (width, height) = rgb_img.dimensions();
    let image_view = ImageView::new(ImageInfo::rgb8(width, height), &rgb_img);
    let window = create_window("Image Display", Default::default()).unwrap();
    window.set_image("displayed_image", image_view).unwrap();
    for event in window.event_channel().unwrap() {
        if let show_image::event::WindowEvent::KeyboardInput(event) = event {
            println!("{:#?}", event);
            if event.input.key_code == Some(show_image::event::VirtualKeyCode::Escape)
                && event.input.state.is_pressed()
            {
                break;
            }
        }
    }
    Ok(())
}
