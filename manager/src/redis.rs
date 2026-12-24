//! Just enough Redis for the dashboard. The `redis` crate doesn't run in a
//! Worker, so this speaks the protocol (RESP) over a Worker socket.

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use worker::{SecureTransport, Socket, Url};

use crate::Error;

/// Stops a wrong or broken server from filling the Worker's memory.
const MAX_REPLY: usize = 4 * 1024 * 1024;

pub struct Redis {
    socket: Socket,
    buffer: Vec<u8>,
}

#[derive(Debug, PartialEq)]
enum Reply {
    Nil,
    Text(String),
    List(Vec<Reply>),
    Error(String),
}

impl Redis {
    pub async fn connect(url: &str) -> Result<Self, Error> {
        let url = Url::parse(url)?;
        let tls = match url.scheme() {
            "redis" => SecureTransport::Off,
            "rediss" => SecureTransport::On,
            other => return Err(format!("unknown Redis URL scheme {other:?}").into()),
        };
        let host = url.host_str().ok_or("the Redis URL has no host")?;
        let socket = Socket::builder()
            .secure_transport(tls)
            .connect(host, url.port().unwrap_or(6379))?;
        let mut redis = Self {
            socket,
            buffer: vec![],
        };
        if let Some(password) = url.password() {
            let user = if url.username().is_empty() {
                "default"
            } else {
                url.username()
            };
            redis.command(&["AUTH", user, password]).await?;
        }
        Ok(redis)
    }

    pub async fn text(&mut self, command: &[&str]) -> Result<Option<String>, Error> {
        match self.command(command).await? {
            Reply::Text(text) => Ok(Some(text)),
            Reply::Nil => Ok(None),
            other => Err(format!("unexpected reply {other:?}").into()),
        }
    }

    pub async fn list(&mut self, command: &[&str]) -> Result<Vec<String>, Error> {
        let Reply::List(items) = self.command(command).await? else {
            return Err("expected a list from Redis".into());
        };
        items
            .into_iter()
            .map(|item| match item {
                Reply::Text(text) => Ok(text),
                other => Err(format!("unexpected list item {other:?}").into()),
            })
            .collect()
    }

    async fn command(&mut self, command: &[&str]) -> Result<Reply, Error> {
        self.socket.write_all(&encode(command)).await?;
        loop {
            if let Some((reply, used)) = parse(&self.buffer)? {
                self.buffer.drain(..used);
                return match reply {
                    Reply::Error(e) => Err(format!("Redis: {e}").into()),
                    reply => Ok(reply),
                };
            }
            if self.buffer.len() > MAX_REPLY {
                return Err("the reply from Redis is too big".into());
            }
            if self.socket.read_buf(&mut self.buffer).await? == 0 {
                return Err("Redis hung up".into());
            }
        }
    }
}

fn encode(command: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", command.len());
    for part in command {
        out += &format!("${}\r\n{part}\r\n", part.len());
    }
    out.into_bytes()
}

/// Reads one reply, and how many bytes it took. `None` means more must arrive first.
fn parse(input: &[u8]) -> Result<Option<(Reply, usize)>, Error> {
    let Some(end) = input.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };
    let line = std::str::from_utf8(&input[..end])?;
    let mut used = end + 2;
    let Some((kind, rest)) = line.split_at_checked(1) else {
        return Err("empty reply from Redis".into());
    };
    let reply = match kind {
        "+" | ":" => Reply::Text(rest.to_owned()),
        "-" => Reply::Error(rest.to_owned()),
        "$" | "*" if rest == "-1" => Reply::Nil,
        "$" => {
            let len: usize = rest.parse()?;
            let end = used.checked_add(len).ok_or("bad length from Redis")?;
            let Some(text) = input.get(used..end) else {
                return Ok(None);
            };
            if input.len() < end + 2 {
                return Ok(None);
            }
            used = end + 2;
            Reply::Text(String::from_utf8(text.to_vec())?)
        }
        "*" => {
            let mut items = vec![];
            for _ in 0..rest.parse::<usize>()? {
                let Some((item, len)) = parse(&input[used..])? else {
                    return Ok(None);
                };
                items.push(item);
                used += len;
            }
            Reply::List(items)
        }
        _ => return Err(format!("unknown reply from Redis: {line:?}").into()),
    };
    Ok(Some((reply, used)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_are_encoded_by_byte_length() {
        assert_eq!(
            encode(&["GET", "é"]),
            "*2\r\n$3\r\nGET\r\n$2\r\né\r\n".as_bytes()
        );
    }

    #[test]
    fn replies_parse_only_once_complete() {
        let text = |t: &str| Reply::Text(t.into());
        let cases = [
            ("+OK\r\n", text("OK")),
            ("$-1\r\n", Reply::Nil),
            ("$4\r\na\r\nb\r\n", text("a\r\nb")),
            ("*0\r\n", Reply::List(vec![])),
            (
                "*2\r\n$1\r\na\r\n$-1\r\n",
                Reply::List(vec![text("a"), Reply::Nil]),
            ),
            ("-NOAUTH no\r\n", Reply::Error("NOAUTH no".into())),
        ];
        for (input, reply) in cases {
            for cut in 0..input.len() {
                assert_eq!(
                    parse(&input.as_bytes()[..cut]).unwrap(),
                    None,
                    "{input:?} {cut}"
                );
            }
            // Bytes of the next reply must be left alone.
            let more = format!("{input}+NEXT\r\n");
            assert_eq!(parse(more.as_bytes()).unwrap(), Some((reply, input.len())));
        }
        assert!(parse(b"?what\r\n").is_err());
        assert!(parse(b"$99999999999999999999\r\n").is_err());
    }
}
