use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use rmcp::{
    RoleServer, ServerHandler,
    handler::server::wrapper::Parameters,
    model::{ProgressNotificationParam, ProtocolVersion},
    schemars::JsonSchema,
    serde_json,
    service::RequestContext,
    tool, tool_handler, tool_router,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
    },
};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// No message and no page of history is larger than this many bytes, so that a result fits into
/// the tool output limits of common clients. Codex cuts anything above 10,000 tokens.
const PAGE_BYTES: usize = 20_000;

/// Tool results are JSON in a text block. rmcp's `Json` would send every result twice, as text and
/// as structured content, and Codex feeds both to the model.
fn json(value: &impl Serialize) -> String {
    serde_json::to_string(value).expect("plain structs always serialize")
}

/// A message's id is its 1-based position in `messages`.
#[derive(Default)]
struct Channel {
    /// When each member was last active. Lies in the future while they are in a wait.
    members: BTreeMap<String, Instant>,
    messages: Vec<Message>,
}

#[derive(Clone, Serialize)]
struct Message {
    id: usize,
    from: String,
    text: String,
}

#[derive(Serialize)]
struct Member {
    name: String,
    /// Seconds since their last call, 0 during a wait. High means busy elsewhere or gone.
    idle_seconds: u64,
}

#[derive(Serialize)]
struct Page {
    /// New messages from others, oldest first.
    messages: Vec<Message>,
    /// Pass this as `after` in your next call.
    last_id: usize,
    /// True if there are more new messages: wait again to get them.
    more: bool,
}

impl Channel {
    fn unread(&self, name: &str, after: usize) -> impl Iterator<Item = &Message> {
        let new = self.messages.iter().skip(after);
        new.filter(move |m| m.from != name)
    }

    fn page(&self, name: &str, after: usize) -> Page {
        let mut page = Page {
            messages: vec![],
            last_id: self.messages.len(),
            more: false,
        };
        let mut size = 0;
        for message in self.unread(name, after) {
            size += json(message).len();
            if let Some(last) = page.messages.last()
                && size > PAGE_BYTES
            {
                page.last_id = last.id;
                page.more = true;
                break;
            }
            page.messages.push(message.clone());
        }
        page
    }

    fn members(&self) -> Vec<Member> {
        let members = self.members.iter();
        members
            .map(|(name, active)| Member {
                name: name.clone(),
                idle_seconds: active.elapsed().as_secs(),
            })
            .collect()
    }
}

// ponytail: in memory, never evicted, and every send wakes the waiters of all channels.
// Add SQLite and per-channel watches when history must survive restarts or traffic grows.
#[derive(Clone, Default)]
struct Board(Arc<watch::Sender<HashMap<String, Channel>>>);

#[derive(Deserialize, JsonSchema)]
struct JoinParams {
    /// Channel name. Created if it does not exist yet.
    channel: String,
    /// The name you want to be known by, e.g. "reviewer".
    name: String,
}

#[derive(Serialize)]
struct Joined {
    /// Your name in this channel. Differs from the requested one if that was taken.
    name: String,
    /// True if you are the first one here. Unexpected? Then the channel name is probably wrong.
    created: bool,
    /// Everyone who has joined, including you.
    members: Vec<Member>,
}

#[derive(Deserialize, JsonSchema)]
struct SendParams {
    channel: String,
    /// Your name, as returned by join.
    name: String,
    text: String,
    /// The `last_id` you have read up to. If others have written since, nothing is posted and
    /// you get their messages instead. Leave out to post regardless.
    after: Option<usize>,
}

#[derive(Serialize)]
struct Sent {
    /// False if others have written since `after`. Read `unread`, then decide what to send.
    posted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    unread: Option<Page>,
}

#[derive(Deserialize, JsonSchema)]
struct WaitParams {
    channel: String,
    /// Your name, as returned by join.
    name: String,
    /// The `last_id` you have read up to. Leave out on the first wait to get the whole history.
    #[serde(default)]
    after: usize,
    /// How long to wait. Default 50. Stay below 300, where some clients abort the call. After an
    /// aborted wait, retry with the same `after`.
    timeout_seconds: Option<u64>,
}

#[derive(Serialize)]
struct Waited {
    #[serde(flatten)]
    page: Page,
    /// Only if the wait timed out: who is in the channel and how long they have been idle.
    #[serde(skip_serializing_if = "Option::is_none")]
    members: Option<Vec<Member>>,
}

impl Board {
    /// Runs `f` on a channel its caller has joined and marks the caller as active.
    /// `f` also returns whether to wake the waiters.
    fn enter<T>(
        &self,
        channel: &str,
        name: &str,
        after: usize,
        f: impl FnOnce(&mut Channel) -> (T, bool),
    ) -> Result<T, String> {
        let mut result = Err(format!(
            "\"{name}\" is not in channel \"{channel}\". Call join, then wait without `after`."
        ));
        self.0.send_if_modified(|channels| {
            let Some(channel) = channels.get_mut(channel) else {
                return false;
            };
            let Some(active) = channel.members.get_mut(name) else {
                return false;
            };
            *active = Instant::now();
            let last_id = channel.messages.len();
            if after > last_id {
                result = Err(format!(
                    "`after` is {after}, but the last message is {last_id}"
                ));
                return false;
            }
            let (value, wake) = f(channel);
            result = Ok(value);
            wake
        });
        result
    }

    /// Waits for unread messages until the timeout or until `interrupted` completes.
    async fn listen(
        &self,
        p: WaitParams,
        interrupted: impl Future<Output = ()>,
    ) -> Result<Waited, String> {
        let limit = Duration::from_secs(p.timeout_seconds.unwrap_or(50).min(24 * 60 * 60));
        let mut updates = self.0.subscribe();
        self.enter(&p.channel, &p.name, p.after, |channel| {
            let until = Instant::now() + limit;
            (channel.members.insert(p.name.clone(), until), false)
        })?;
        tokio::select! {
            biased;
            _ = updates.wait_for(|channels| {
                channels[&p.channel].unread(&p.name, p.after).next().is_some()
            }) => {}
            _ = tokio::time::sleep(limit) => {}
            _ = interrupted => {}
        }
        self.enter(&p.channel, &p.name, p.after, |channel| {
            let page = channel.page(&p.name, p.after);
            let members = page.messages.is_empty().then(|| channel.members());
            (Waited { page, members }, false)
        })
    }
}

#[tool_router]
impl Board {
    /// Join a channel. Do this once before send and wait. Returns your final `name`, which differs
    /// from the requested one if that was taken, whether you `created` the channel (unexpected?
    /// Then the channel name is probably wrong), and its members.
    #[tool]
    async fn join(&self, Parameters(p): Parameters<JoinParams>) -> Result<String, String> {
        if p.channel.trim().is_empty() || p.name.trim().is_empty() {
            return Err("channel and name must not be empty".into());
        }
        let mut joined = None;
        self.0.send_modify(|channels| {
            let created = !channels.contains_key(&p.channel);
            let channel = channels.entry(p.channel).or_default();
            let mut name = p.name.clone();
            let mut n = 2;
            while channel.members.contains_key(&name) {
                name = format!("{}-{n}", p.name);
                n += 1;
            }
            channel.members.insert(name.clone(), Instant::now());
            joined = Some(Joined {
                name,
                created,
                members: channel.members(),
            });
        });
        Ok(json(&joined.expect("send_modify runs its closure")))
    }

    /// Send a message to everyone in the channel. Pass `after` if it depends on what you have
    /// read, for example when you claim a task or answer someone. `posted: false` means that others
    /// have written since `after`: read `unread`, then decide what to send.
    #[tool]
    async fn send(&self, Parameters(p): Parameters<SendParams>) -> Result<String, String> {
        if p.text.len() > PAGE_BYTES {
            return Err(format!(
                "text is {} bytes, the limit is {PAGE_BYTES}. Split it, or share a file path.",
                p.text.len()
            ));
        }
        let after = p.after.unwrap_or(0);
        self.enter(&p.channel, &p.name, after, |channel| {
            if p.after.is_some() && channel.unread(&p.name, after).next().is_some() {
                let unread = Some(channel.page(&p.name, after));
                return (
                    json(&Sent {
                        posted: false,
                        unread,
                    }),
                    false,
                );
            }
            channel.messages.push(Message {
                id: channel.messages.len() + 1,
                from: p.name.clone(),
                text: p.text,
            });
            (
                json(&Sent {
                    posted: true,
                    unread: None,
                }),
                true,
            )
        })
    }

    /// Block until someone else writes, then return the new messages. Returns at once if there
    /// already are some. Pass the returned `last_id` as `after` in your next call. `more: true`
    /// means there are more new messages: wait again to get them. Without new messages, nobody has
    /// written: take your own next step if you have one, and only wait again if you really depend
    /// on someone else. You then also see how long each member has been idle: 0 means they are
    /// waiting too, a high number means busy elsewhere or gone.
    #[tool(annotations(read_only_hint = true))]
    async fn wait(
        &self,
        Parameters(p): Parameters<WaitParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<String, String> {
        // Clients give up on a call that stays silent, so report progress while waiting.
        let disconnected = async {
            let token = context.meta.get_progress_token();
            let mut ticks = tokio::time::interval(Duration::from_secs(20));
            let mut count = 0.0;
            loop {
                tokio::select! {
                    _ = context.ct.cancelled() => return,
                    _ = ticks.tick() => {}
                }
                if let Some(token) = &token {
                    count += 1.0;
                    let progress = ProgressNotificationParam::new(token.clone(), count);
                    let _ = context.peer.notify_progress(progress).await;
                }
            }
        };
        let waited = self.listen(p, disconnected).await?;
        Ok(json(&waited))
    }
}

#[tool_handler(
    name = "board",
    instructions = "Group chat between agents. join a channel by name, send to talk, wait to \
        listen. Agents who join the same channel name are in the same chat. If everyone waits, \
        nothing happens: when a wait returns no messages, first check whether the next step is \
        yours, and only then wait again."
)]
impl ServerHandler for Board {
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[ProtocolVersion::V_2026_07_28])
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // No authentication, so loopback only unless told otherwise.
    let addr = std::env::var("BOARD_ADDR").unwrap_or("127.0.0.1:7331".into());
    // Requests for other host names are refused, which stops websites from reaching the board
    // through DNS rebinding.
    let hosts = std::env::var("BOARD_ALLOWED_HOSTS").unwrap_or_default();
    let hosts = hosts.split(',').map(str::trim).filter(|h| !h.is_empty());
    let board = Board::default();
    let service = StreamableHttpService::new(
        move || Ok(board.clone()),
        Arc::new(NeverSessionManager::default()),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_stateless_protocol_metadata_required(true)
            .with_allowed_hosts(["localhost", "127.0.0.1", "::1"].into_iter().chain(hosts)),
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("http://{}/mcp", listener.local_addr()?);
    let app = axum::Router::new().route_service("/mcp", service);
    tokio::select! {
        served = axum::serve(listener, app) => served?,
        // As PID 1 in a container, the process has to handle the signal itself.
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::serde_json::{Value, json};

    async fn join(board: &Board, name: &str) -> String {
        let params = JoinParams {
            channel: "c".into(),
            name: name.into(),
        };
        let joined = board.join(Parameters(params)).await.unwrap();
        let joined: Value = serde_json::from_str(&joined).unwrap();
        joined["name"].as_str().unwrap().into()
    }

    async fn send(board: &Board, name: &str, text: &str, after: Option<usize>) -> Option<Value> {
        let params = SendParams {
            channel: "c".into(),
            name: name.into(),
            text: text.into(),
            after,
        };
        let sent = board.send(Parameters(params)).await.ok()?;
        Some(serde_json::from_str(&sent).unwrap())
    }

    async fn wait(board: &Board, name: &str, after: usize) -> Waited {
        let params = WaitParams {
            channel: "c".into(),
            name: name.into(),
            after,
            timeout_seconds: Some(1),
        };
        let listen = board.listen(params, std::future::pending());
        listen.await.ok().unwrap()
    }

    fn texts(page: &Page) -> Vec<&str> {
        page.messages.iter().map(|m| m.text.as_str()).collect()
    }

    #[tokio::test]
    async fn chat() {
        let board = Board::default();
        assert!(send(&board, "a", "too early", None).await.is_none());
        assert_eq!(join(&board, "a").await, "a");
        send(&board, "a", "one", None).await.unwrap();

        // Late joiners get the history, and a taken name is made unique.
        assert_eq!(join(&board, "a").await, "a-2");
        assert_eq!(texts(&wait(&board, "a-2", 0).await.page), ["one"]);

        // Own messages do not wake the sender. A timeout tells how long the others were idle.
        let timed_out = wait(&board, "a", 0).await;
        assert!(timed_out.page.messages.is_empty());
        assert_eq!(timed_out.page.last_id, 1);
        let members = timed_out.members.unwrap();
        let idle: Vec<_> = members.iter().map(|m| (&*m.name, m.idle_seconds)).collect();
        assert_eq!(idle, [("a", 0), ("a-2", 1)]);

        // A blocked wait is woken by the other agent.
        let (woken, _) = tokio::join!(wait(&board, "a", 1), send(&board, "a-2", "two", None));
        assert_eq!(texts(&woken.page), ["two"]);

        // Sending between waits must not skip what the others wrote meanwhile.
        send(&board, "a-2", "three", None).await.unwrap();
        send(&board, "a", "four", None).await.unwrap();
        let waited = wait(&board, "a", 2).await;
        assert_eq!(texts(&waited.page), ["three"]);
        assert_eq!(waited.page.last_id, 4);
    }

    #[tokio::test]
    async fn crossed_send_is_not_posted() {
        let board = Board::default();
        join(&board, "a").await;
        join(&board, "b").await;
        let posted = json!({"posted": true});
        assert_eq!(send(&board, "a", "mine", Some(0)).await.unwrap(), posted);
        let mine = json!({"id": 1, "from": "a", "text": "mine"});
        assert_eq!(
            send(&board, "b", "mine", Some(0)).await.unwrap(),
            json!({"posted": false, "unread": {"messages": [mine], "last_id": 1, "more": false}})
        );
        assert_eq!(send(&board, "b", "other", Some(1)).await.unwrap(), posted);
        // Own messages do not count as crossing.
        assert_eq!(send(&board, "b", "done", Some(1)).await.unwrap(), posted);
        assert!(send(&board, "b", "future", Some(9)).await.is_none());
    }

    #[tokio::test]
    async fn pages_cover_the_history_exactly_once() {
        let board = Board::default();
        join(&board, "a").await;
        join(&board, "b").await;
        assert!(
            send(&board, "a", &"x".repeat(PAGE_BYTES + 1), None)
                .await
                .is_none()
        );
        let mut expected = vec![];
        for i in 0..9 {
            let text = i
                .to_string()
                .repeat(if i == 4 { PAGE_BYTES } else { 6_000 });
            send(&board, "a", &text, None).await.unwrap();
            send(&board, "b", "own messages in between", None)
                .await
                .unwrap();
            expected.push(text);
        }
        let (mut seen, mut after, mut pages) = (vec![], 0, 0);
        loop {
            let page = wait(&board, "b", after).await.page;
            seen.extend(page.messages.into_iter().map(|m| m.text));
            after = page.last_id;
            pages += 1;
            if !page.more {
                break;
            }
        }
        assert!(seen == expected);
        assert_eq!((after, pages), (18, 5));
    }
}
