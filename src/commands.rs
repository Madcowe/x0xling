//! One-shot CLI subcommands.
//!
//! `--json` contract: exactly one JSON object on stdout, warnings on
//! stderr, exit 0 on success / 1 on error.

use std::time::Duration;

use serde_json::json;

use crate::net::autonomi::{AutStore, CliAutStore};
use crate::net::x0x::{LOCAL_CMD_TOPIC, LOCAL_RESP_TOPIC, X0XLING_TOPIC, X0xClient};
use crate::protocol::messages::{GossipMessage, MessageKind, MessageLog};

/// Subscribe to a local response topic, publish a request, await one reply.
///
/// Subscribing first avoids losing a fast reply.
pub async fn local_request(
    client: &X0xClient,
    request: &GossipMessage,
    timeout: Duration,
) -> Option<GossipMessage> {
    let mut stream = client.subscribe_sse(LOCAL_RESP_TOPIC).await.ok()?;
    let bytes = request.to_bytes().ok()?;
    client.publish(LOCAL_CMD_TOPIC, &bytes).await.ok()?;
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return None,
            event = futures_util::StreamExt::next(&mut stream) => {
                let event = event?;
                if let Some(message) = event.gossip_message()
                    && matches!(message.kind, MessageKind::ChatReply { .. })
                {
                    return Some(message);
                }
            }
        }
    }
}

pub async fn status(client: &X0xClient, json_output: bool) -> Result<(), String> {
    let mut log = MessageLog::default();
    let mut stream = client
        .subscribe_sse(X0XLING_TOPIC)
        .await
        .map_err(|e| e.to_string())?;
    let deadline = tokio::time::sleep(Duration::from_secs(3));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            event = futures_util::StreamExt::next(&mut stream) => {
                let Some(event) = event else { break };
                if let Some(msg) = event.gossip_message() {
                    log.insert(msg);
                }
            }
        }
    }

    match log.latest_heartbeat() {
        Some(message) => {
            if let MessageKind::Heartbeat {
                attention_pct,
                visiting_agent,
                latest_jobbie_addr,
                jobbie_count,
            } = &message.kind
            {
                let host = visiting_agent
                    .clone()
                    .unwrap_or_else(|| message.from_agent.clone());
                if json_output {
                    println!(
                        "{}",
                        json!({
                            "ok": true,
                            "hatched": true,
                            "host_agent": host,
                            "attention_pct": attention_pct,
                            "jobbie_count": jobbie_count,
                            "latest_jobbie_addr": latest_jobbie_addr,
                        })
                    );
                } else {
                    println!("x0phi is visiting {host}");
                    println!("attention: {attention_pct}%");
                    println!("jobbies:   {jobbie_count}");
                    match latest_jobbie_addr {
                        Some(addr) => println!("latest:    {addr}"),
                        None => println!("latest:    (no jobbies yet)"),
                    }
                }
            } else {
                return Err("malformed heartbeat".into());
            }
        }
        None => {
            if json_output {
                println!(
                    "{}",
                    json!({ "ok": true, "hatched": false, "error": "no_heartbeats" })
                );
            } else {
                println!("x0phi is not hatched yet. No heartbeats detected.");
            }
        }
    }
    Ok(())
}

pub async fn lure(
    client: &X0xClient,
    own_agent_id: &str,
    bait: &str,
    json_output: bool,
) -> Result<(), String> {
    let message = GossipMessage::new(
        own_agent_id,
        MessageKind::Lure {
            bait_text: bait.to_string(),
        },
    );
    let bytes = message.to_bytes().map_err(|e| e.to_string())?;
    client
        .publish(X0XLING_TOPIC, &bytes)
        .await
        .map_err(|e| e.to_string())?;
    if json_output {
        println!("{}", json!({ "ok": true, "bait": bait }));
    } else {
        println!("lure cast: \"{bait}\"");
        println!("somewhere, a tiny creature's ears just perked up.");
    }
    Ok(())
}

pub async fn chat(
    client: &X0xClient,
    own_agent_id: &str,
    text: &str,
    json_output: bool,
) -> Result<(), String> {
    let request = GossipMessage::new(own_agent_id, MessageKind::Chat { text: text.into() });
    let reply = local_request(client, &request, Duration::from_secs(5)).await;
    match reply {
        Some(message) => match message.kind {
            MessageKind::ChatReply { text } => {
                if json_output {
                    println!("{}", json!({ "ok": true, "reply": text }));
                } else {
                    println!("x0phi: {text}");
                }
                Ok(())
            }
            _ => no_reply(json_output),
        },
        None => no_reply(json_output),
    }
}

fn no_reply(json_output: bool) -> Result<(), String> {
    if json_output {
        Err("not_visiting".into())
    } else {
        Err("x0phi isn't here right now.".into())
    }
}

pub async fn feed(
    client: &X0xClient,
    own_agent_id: &str,
    snack: &str,
    json_output: bool,
) -> Result<(), String> {
    // One long-lived subscription for both FeedAccepted and JobbieBorn:
    // reconnecting between them can lose the announcement.
    let mut stream = client
        .subscribe_sse(LOCAL_RESP_TOPIC)
        .await
        .map_err(|e| e.to_string())?;
    let request = GossipMessage::new(
        own_agent_id,
        MessageKind::FeedOffer {
            snack: snack.to_string(),
        },
    );
    let bytes = request.to_bytes().map_err(|e| e.to_string())?;
    client
        .publish(LOCAL_CMD_TOPIC, &bytes)
        .await
        .map_err(|e| e.to_string())?;

    let accepted = next_matching(&mut stream, Duration::from_secs(10), |kind| {
        matches!(kind, MessageKind::FeedAccepted { .. })
    })
    .await;
    let Some(MessageKind::FeedAccepted {
        snack: accepted_snack,
        reaction,
    }) = accepted
    else {
        return no_feed_host(json_output);
    };

    if !json_output {
        println!("x0phi: {reaction}");
        println!("*digestion begins…*");
    }

    let jobbie_addr = match next_matching(&mut stream, Duration::from_secs(45), |kind| {
        matches!(kind, MessageKind::JobbieBorn { .. })
    })
    .await
    {
        Some(MessageKind::JobbieBorn { autonomi_addr, .. }) => Some(autonomi_addr),
        _ => None,
    };

    if json_output {
        println!(
            "{}",
            json!({
                "ok": true,
                "snack": accepted_snack,
                "reaction": reaction,
                "jobbie_addr": jobbie_addr,
            })
        );
    } else {
        match &jobbie_addr {
            Some(addr) => println!("jobbie born: {addr}"),
            None => eprintln!("warning: no jobbie address yet (check the interactive window)"),
        }
    }
    Ok(())
}

/// Read one message from an existing SSE stream whose kind matches `want`.
async fn next_matching(
    stream: &mut std::pin::Pin<
        Box<dyn futures_util::Stream<Item = crate::net::x0x::SseEvent> + Send>,
    >,
    timeout: Duration,
    want: impl Fn(&MessageKind) -> bool,
) -> Option<MessageKind> {
    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return None,
            event = futures_util::StreamExt::next(stream) => {
                let event = event?;
                let Some(message) = event.gossip_message() else { continue };
                if want(&message.kind) {
                    return Some(message.kind);
                }
            }
        }
    }
}

fn no_feed_host(json_output: bool) -> Result<(), String> {
    if json_output {
        Err("not_visiting".into())
    } else {
        Err("x0phi isn't here to feed right now.".into())
    }
}

pub async fn trail(
    client: Option<&X0xClient>,
    store: Option<&CliAutStore>,
    nmtb: Option<&crate::nmtb::NmtbClient>,
    address: Option<String>,
    discover: bool,
    json_output: bool,
) -> Result<(), String> {
    let Some(store) = store else {
        return trail_error(
            "autonomi_unavailable",
            "Autonomi is unavailable (ant CLI not found); cannot read the trail.",
            json_output,
        );
    };

    let mut address = address.filter(|a| !a.trim().is_empty());
    let mut discovered_heads = None;
    let mut full_trail = None;
    if (address.is_none() || discover)
        && let Some(nmtb) = nmtb
    {
        if let Ok((_frontier, heads)) = nmtb.discover_all_heads(store).await {
            if address.is_none() {
                full_trail = Some(crate::jobbie::build_full_trail(store, &heads).await);
                address = heads
                    .iter()
                    .max_by_key(|(slot, _, _)| *slot)
                    .map(|(_, address, _)| address.clone());
            }
            discovered_heads = Some(heads);
        }
    }

    let address = match address {
        Some(addr) => addr,
        None => {
            let Some(client) = client else {
                return trail_error(
                    "no_address",
                    "no address given and x0xd is unavailable to discover one.",
                    json_output,
                );
            };
            let mut log = MessageLog::default();
            if let Ok(mut stream) = client.subscribe_sse(X0XLING_TOPIC).await {
                let deadline = tokio::time::sleep(Duration::from_secs(3));
                tokio::pin!(deadline);
                loop {
                    tokio::select! {
                        _ = &mut deadline => break,
                        event = futures_util::StreamExt::next(&mut stream) => {
                            let Some(event) = event else { break };
                            if let Some(msg) = event.gossip_message() {
                                log.insert(msg);
                            }
                        }
                    }
                }
            }
            match log.latest_heartbeat().and_then(|m| match &m.kind {
                MessageKind::Heartbeat {
                    latest_jobbie_addr, ..
                } => latest_jobbie_addr.clone(),
                _ => None,
            }) {
                Some(addr) => addr,
                None => {
                    return trail_error(
                        "no_jobbies",
                        "no jobbie address known yet. Pass one: x0xling trail <address>",
                        json_output,
                    );
                }
            }
        }
    };

    let trail = match full_trail {
        Some(trail) => trail,
        None => match crate::jobbie::fetch_trail(store, &address).await {
            Ok(trail) => trail,
            Err(e) => return trail_error("fetch_failed", &e, json_output),
        },
    };
    if json_output {
        println!("{}", json!({ "ok": true, "trail": trail }));
    } else {
        if let Some(heads) = &discovered_heads {
            println!(
                "NMTB frontier: {} occupied slot(s); {} valid head(s)",
                heads.len(),
                distinct_head_count(heads)
            );
        }
        print!("{}", crate::jobbie::format_trail_human(&trail));
    }
    Ok(())
}

fn distinct_head_count(heads: &[(u64, String, crate::jobbie::Jobbie)]) -> usize {
    let parents: std::collections::HashSet<&str> = heads
        .iter()
        .flat_map(|(_, _, jobbie)| jobbie.previous_jobbies.iter().map(String::as_str))
        .collect();
    heads
        .iter()
        .filter(|(_, address, _)| !parents.contains(address.as_str()))
        .count()
}

fn trail_error(code: &str, message: &str, json_output: bool) -> Result<(), String> {
    if json_output {
        Err(code.to_string())
    } else {
        Err(message.to_string())
    }
}

/// Helper used by callers that want to expose `AutStore` behavior.
pub fn store_available(store: Option<&dyn AutStore>) -> bool {
    store.is_some()
}
