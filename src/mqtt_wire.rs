use crate::cli::Proto;

pub const PKT_CONNECT: u8 = 1;
pub const PKT_CONNACK: u8 = 2;
pub const PKT_PUBLISH: u8 = 3;
pub const PKT_PUBACK: u8 = 4;
pub const PKT_PUBREC: u8 = 5;
pub const PKT_PUBREL: u8 = 6;
pub const PKT_PUBCOMP: u8 = 7;
pub const PKT_SUBSCRIBE: u8 = 8;
pub const PKT_SUBACK: u8 = 9;
pub const PKT_PINGREQ: u8 = 12;
pub const PKT_PINGRESP: u8 = 13;

pub const PINGREQ_BYTES: [u8; 2] = [PKT_PINGREQ << 4, 0x00];

#[inline(always)]
pub fn encode_vbi(mut len: usize, out: &mut Vec<u8>) {
    loop {
        let mut byte = (len & 0x7F) as u8;
        len >>= 7;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
}

/// Decode MQTT Variable Byte Integer.
/// Returns `Ok(Some((value, bytes_consumed)))`, `Ok(None)` if incomplete, `Err(())` if malformed.
#[inline(always)]
pub fn decode_vbi(buf: &[u8]) -> Result<Option<(usize, usize)>, ()> {
    if buf.is_empty() {
        return Ok(None);
    }
    let b0 = buf[0];
    if (b0 & 0x80) == 0 {
        return Ok(Some((b0 as usize, 1)));
    }
    let mut val = (b0 & 0x7F) as usize;
    let mut shift = 7u32;
    for i in 1..4 {
        if i >= buf.len() {
            return Ok(None);
        }
        let b = buf[i];
        val |= ((b & 0x7F) as usize) << shift;
        if (b & 0x80) == 0 {
            return Ok(Some((val, i + 1)));
        }
        shift += 7;
    }
    Err(())
}

#[inline(always)]
fn push_str(buf: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    let len = bytes.len();
    buf.push((len >> 8) as u8);
    buf.push((len & 0xFF) as u8);
    buf.extend_from_slice(bytes);
}

pub fn build_connect_packet(
    proto: Proto,
    client_id: &str,
    keepalive: u16,
    username: Option<&str>,
    password: Option<&str>,
) -> Vec<u8> {
    let mut body = Vec::with_capacity(64 + client_id.len());
    // Protocol Name "MQTT"
    push_str(&mut body, "MQTT");
    // Protocol Level: 4 = 3.1.1, 5 = 5.0
    body.push(match proto {
        Proto::Mqtt311 => 4,
        Proto::Mqtt5 => 5,
    });
    // Connect Flags: bit 1 = Clean Start/Session
    let mut flags: u8 = 0x02;
    if username.is_some() {
        flags |= 0x80;
    }
    if password.is_some() {
        flags |= 0x40;
    }
    body.push(flags);
    body.push((keepalive >> 8) as u8);
    body.push((keepalive & 0xFF) as u8);

    if proto == Proto::Mqtt5 {
        // Properties length = 0
        body.push(0x00);
    }

    push_str(&mut body, client_id);
    if let Some(u) = username {
        push_str(&mut body, u);
    }
    if let Some(p) = password {
        push_str(&mut body, p);
    }

    let mut pkt = Vec::with_capacity(5 + body.len());
    pkt.push(PKT_CONNECT << 4);
    encode_vbi(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

pub fn build_subscribe_packet(proto: Proto, packet_id: u16, topic: &str, qos: u8) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + topic.len());
    body.push((packet_id >> 8) as u8);
    body.push((packet_id & 0xFF) as u8);
    if proto == Proto::Mqtt5 {
        body.push(0x00); // Properties length = 0
    }
    push_str(&mut body, topic);
    body.push(qos & 0x03);

    let mut pkt = Vec::with_capacity(5 + body.len());
    pkt.push((PKT_SUBSCRIBE << 4) | 0x02);
    encode_vbi(body.len(), &mut pkt);
    pkt.extend_from_slice(&body);
    pkt
}

#[inline(always)]
pub fn write_puback(packet_id: u16, out: &mut Vec<u8>) {
    out.extend_from_slice(&[
        PKT_PUBACK << 4,
        0x02,
        (packet_id >> 8) as u8,
        (packet_id & 0xFF) as u8,
    ]);
}

#[inline(always)]
pub fn write_pubrec(packet_id: u16, out: &mut Vec<u8>) {
    out.extend_from_slice(&[
        PKT_PUBREC << 4,
        0x02,
        (packet_id >> 8) as u8,
        (packet_id & 0xFF) as u8,
    ]);
}

#[inline(always)]
pub fn write_pubrel(packet_id: u16, out: &mut Vec<u8>) {
    out.extend_from_slice(&[
        (PKT_PUBREL << 4) | 0x02,
        0x02,
        (packet_id >> 8) as u8,
        (packet_id & 0xFF) as u8,
    ]);
}

#[inline(always)]
pub fn write_pubcomp(packet_id: u16, out: &mut Vec<u8>) {
    out.extend_from_slice(&[
        PKT_PUBCOMP << 4,
        0x02,
        (packet_id >> 8) as u8,
        (packet_id & 0xFF) as u8,
    ]);
}

/// Pre-built wire-format PUBLISH template for zero-alloc hot-path emission.
#[derive(Clone)]
pub struct PublishTemplate {
    pub bytes: Vec<u8>,
    pub pid_offset: usize,
    pub payload_offset: usize,
    pub qos: u8,
}

impl PublishTemplate {
    pub fn new(proto: Proto, topic: &str, qos: u8, payload_len: usize) -> Self {
        let mut body = Vec::with_capacity(8 + topic.len() + payload_len);
        push_str(&mut body, topic);

        let pid_offset_in_body = body.len();
        if qos > 0 {
            body.push(0);
            body.push(1);
        }
        if proto == Proto::Mqtt5 {
            body.push(0x00); // Properties length = 0
        }
        let payload_offset_in_body = body.len();
        body.resize(payload_offset_in_body + payload_len, b'x');

        let mut pkt = Vec::with_capacity(5 + body.len());
        pkt.push((PKT_PUBLISH << 4) | ((qos & 0x03) << 1));
        encode_vbi(body.len(), &mut pkt);
        let header_len = pkt.len();
        pkt.extend_from_slice(&body);

        Self {
            bytes: pkt,
            pid_offset: header_len + pid_offset_in_body,
            payload_offset: header_len + payload_offset_in_body,
            qos,
        }
    }

    /// Stamp packet ID and/or 8-byte monotonic timestamp in-place and append to batch buffer.
    #[inline(always)]
    pub fn emit_into(&mut self, packet_id: u16, ts_ns: Option<u64>, out: &mut Vec<u8>) {
        if self.qos > 0 {
            self.bytes[self.pid_offset] = (packet_id >> 8) as u8;
            self.bytes[self.pid_offset + 1] = (packet_id & 0xFF) as u8;
        }
        if let Some(ns) = ts_ns {
            let le = ns.to_le_bytes();
            self.bytes[self.payload_offset..self.payload_offset + 8].copy_from_slice(&le);
        }
        out.extend_from_slice(&self.bytes);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrameEvent<'a> {
    Connack {
        reason_code: u8,
    },
    Suback {
        success: bool,
    },
    Puback {
        packet_id: u16,
    },
    Pubrec {
        packet_id: u16,
    },
    Pubrel {
        packet_id: u16,
    },
    Pubcomp {
        packet_id: u16,
    },
    Publish {
        qos: u8,
        packet_id: u16,
        payload: &'a [u8],
    },
    Pingresp,
    Other,
}

/// Parse as many complete MQTT frames as available in `buf[pos..]`.
/// Advances `pos` past all consumed complete frames.
#[inline]
pub fn parse_frames<'a, F>(
    buf: &'a [u8],
    pos: &mut usize,
    proto: Proto,
    mut on_frame: F,
) -> Result<(), ()>
where
    F: FnMut(FrameEvent<'a>),
{
    while *pos < buf.len() {
        let rem = &buf[*pos..];
        let first = rem[0];
        let Some((rem_len, vbi_len)) = decode_vbi(&rem[1..])? else {
            break;
        };
        let total_len = 1 + vbi_len + rem_len;
        if rem.len() < total_len {
            break;
        }
        let body = &rem[1 + vbi_len..total_len];
        let pkt_type = first >> 4;

        match pkt_type {
            PKT_PUBLISH => {
                if body.len() < 2 {
                    return Err(());
                }
                let topic_len = ((body[0] as usize) << 8) | (body[1] as usize);
                let mut idx = 2 + topic_len;
                if idx > body.len() {
                    return Err(());
                }
                let qos = (first >> 1) & 0x03;
                if qos == 3 {
                    return Err(());
                }
                let mut packet_id = 0u16;
                if qos > 0 {
                    if idx + 2 > body.len() {
                        return Err(());
                    }
                    packet_id = ((body[idx] as u16) << 8) | (body[idx + 1] as u16);
                    idx += 2;
                }
                if proto == Proto::Mqtt5 {
                    let Some((prop_len, prop_vbi)) = decode_vbi(&body[idx..])? else {
                        return Err(());
                    };
                    idx += prop_vbi + prop_len;
                    if idx > body.len() {
                        return Err(());
                    }
                }
                on_frame(FrameEvent::Publish {
                    qos,
                    packet_id,
                    payload: &body[idx..],
                });
            }
            PKT_PUBACK => {
                if body.len() < 2 {
                    return Err(());
                }
                let packet_id = ((body[0] as u16) << 8) | (body[1] as u16);
                on_frame(FrameEvent::Puback { packet_id });
            }
            PKT_PUBREC => {
                if body.len() < 2 {
                    return Err(());
                }
                let packet_id = ((body[0] as u16) << 8) | (body[1] as u16);
                on_frame(FrameEvent::Pubrec { packet_id });
            }
            PKT_PUBREL => {
                if body.len() < 2 {
                    return Err(());
                }
                let packet_id = ((body[0] as u16) << 8) | (body[1] as u16);
                on_frame(FrameEvent::Pubrel { packet_id });
            }
            PKT_PUBCOMP => {
                if body.len() < 2 {
                    return Err(());
                }
                let packet_id = ((body[0] as u16) << 8) | (body[1] as u16);
                on_frame(FrameEvent::Pubcomp { packet_id });
            }
            PKT_CONNACK => {
                if body.len() < 2 {
                    return Err(());
                }
                on_frame(FrameEvent::Connack {
                    reason_code: body[1],
                });
            }
            PKT_SUBACK => {
                if body.len() < 3 {
                    return Err(());
                }
                let codes_start = if proto == Proto::Mqtt5 {
                    let Some((len, used)) = decode_vbi(&body[2..])? else {
                        return Err(());
                    };
                    2 + used + len
                } else {
                    2
                };
                if codes_start >= body.len() {
                    return Err(());
                }
                on_frame(FrameEvent::Suback {
                    success: body[codes_start..].iter().all(|&code| code < 0x80),
                });
            }
            PKT_PINGRESP => on_frame(FrameEvent::Pingresp),
            _ => on_frame(FrameEvent::Other),
        }

        *pos += total_len;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_reserved_publish_qos() {
        let mut pos = 0;
        assert!(parse_frames(&[0x36, 2, 0, 0], &mut pos, Proto::Mqtt311, |_| {}).is_err());
    }

    #[test]
    fn suback_reports_rejection_and_rejects_truncation() {
        for (proto, frame) in [
            (Proto::Mqtt311, vec![0x90, 3, 0, 1, 0x80]),
            (Proto::Mqtt5, vec![0x90, 4, 0, 1, 0, 0x87]),
        ] {
            let mut pos = 0;
            let mut success = true;
            parse_frames(&frame, &mut pos, proto, |event| {
                if let FrameEvent::Suback { success: accepted } = event {
                    success = accepted;
                }
            })
            .unwrap();
            assert!(!success);
        }
        let mut pos = 0;
        assert!(parse_frames(&[0x90, 2, 0, 1], &mut pos, Proto::Mqtt311, |_| {}).is_err());
    }

    #[test]
    fn vbi_roundtrip() {
        for &val in &[0usize, 1, 127, 128, 16383, 16384, 2_097_151, 268_435_455] {
            let mut enc = Vec::new();
            encode_vbi(val, &mut enc);
            let (dec, consumed) = decode_vbi(&enc).unwrap().unwrap();
            assert_eq!(dec, val);
            assert_eq!(consumed, enc.len());
        }
    }

    #[test]
    fn publish_template_and_parse_qos1_mqtt5() {
        let mut tpl = PublishTemplate::new(Proto::Mqtt5, "a/b", 1, 16);
        let mut wire = Vec::new();
        tpl.emit_into(0x1234, Some(987_654_321), &mut wire);

        let mut pos = 0;
        let mut events = Vec::new();
        parse_frames(&wire, &mut pos, Proto::Mqtt5, |ev| {
            if let FrameEvent::Publish {
                qos,
                packet_id,
                payload,
            } = ev
            {
                assert_eq!(qos, 1);
                assert_eq!(packet_id, 0x1234);
                assert_eq!(payload.len(), 16);
                let ts = u64::from_le_bytes(payload[..8].try_into().unwrap());
                assert_eq!(ts, 987_654_321);
                events.push(packet_id);
            }
        })
        .unwrap();
        assert_eq!(pos, wire.len());
        assert_eq!(events, vec![0x1234]);
    }
}
