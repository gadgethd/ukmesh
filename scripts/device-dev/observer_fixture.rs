//! Host-only test example for a disposable copy of the exact reviewed MCRS
//! tree. No hardware, sockets or real credentials. Read a random challenge
//! from a pipe and send length-prefixed binary frames back only to the test.
use mcrs_repeater::app::{
    config::{Bandwidth, CodingRate, RadioConfig, SpreadingFactor},
    identity::{Identity, PrivateKey},
    mqtt::{self, AuthMode, Direction, MqttConfig, PacketEvent, StatusStats},
};
use std::{
    fs::File,
    io::{self, Read, Write},
};

fn main() -> io::Result<()> {
    let mut request = [0u8; 65];
    io::stdin().read_exact(&mut request)?;
    let model = ["Heltec V4", "Heltec V3", "Heltec Wireless Stick Lite V3"][request[0] as usize];
    let mut seed = [0; 32];
    File::open("/dev/urandom")?.read_exact(&mut seed)?;
    let identity = Identity::from_private_key(PrivateKey::Seed(seed));
    let key = identity.public_key();
    let mut challenge = b"UKMesh MQTT enrollment v1:".to_vec();
    challenge.extend_from_slice(&request[1..]);
    let signature = identity.sign(&challenge);
    let now = 1_767_225_600;
    let config = MqttConfig {
        host: "wss://dev.ukmesh.com/mqtt-device".into(),
        auth: AuthMode::Device,
        iata: "LHR".into(),
        topic_root: "meshcore-test/{IATA}/{PUBLIC_KEY}/packets".into(),
        ..Default::default()
    };
    let radio = RadioConfig {
        receive_frequency_hz: 869_618_000,
        spreading_factor: SpreadingFactor::Sf8,
        bandwidth: Bandwidth::Khz62_5,
        coding_rate: CodingRate::Cr4_8,
        transmit_power_dbm: 14,
        rx_boost: true,
        fem_rx_gain: true,
        fem_tx_gain: true,
    };
    let packets = mqtt::packets_topic(&config, key);
    let status = mqtt::status_topic(&packets);
    let (user, password) = config.credentials(key, now, |m| identity.sign(m)).unwrap();
    let id = format!("mcrs-{:02x}{:02x}{:02x}-1", key[0], key[1], key[2]);
    let name = "DEV bench";
    let state = |online| {
        mqtt::status_json(
            key,
            online,
            true,
            name,
            model,
            "0.3.1+e2776a2d",
            radio,
            now,
            StatusStats::default(),
        )
    };
    let packet = |direction| {
        let event = PacketEvent::new(direction, &[0x0d, 0x00, 0xde, 0xad, 0xbe, 0xef], -92, 9);
        mqtt::publish_packet(&packets, &mqtt::packet_json(&event, key, name), false)
    };
    let mut out = io::stdout().lock();
    out.write_all(key)?;
    out.write_all(&signature)?;
    for bytes in [
        mqtt::connect_packet((&user, &password), &id, &status, &state(false)),
        mqtt::publish_packet(&status, &state(true), true),
        packet(Direction::Tx),
        packet(Direction::Rx),
    ] {
        out.write_all(&(bytes.len() as u32).to_be_bytes())?;
        out.write_all(&bytes)?;
    }
    Ok(())
}
