use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    io::Write,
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

/// The longest text a message can have. Codex cuts tool results above 10,000 tokens.
const MESSAGE_BYTES: usize = 20_000;
/// Lists show longer texts only as a preview, because every member pays for reading them.
const INLINE_BYTES: usize = 2_000;
const PREVIEW_BYTES: usize = 500;
/// Roughly the size of a list of messages.
const PAGE_BYTES: usize = 6_000;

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
    /// Set if `text` is only an excerpt.
    #[serde(skip_serializing_if = "Option::is_none")]
    full_bytes: Option<usize>,
}

impl Message {
    /// Shortens a long text to the part around byte `at`.
    fn excerpt(&self, at: usize) -> Self {
        let mut message = self.clone();
        if self.text.len() > INLINE_BYTES {
            let start = at.saturating_sub(PREVIEW_BYTES / 2);
            let start = self.text.floor_char_boundary(start);
            let end = self.text.floor_char_boundary(start + PREVIEW_BYTES);
            message.text = self.text[start..end].into();
            message.full_bytes = Some(self.text.len());
        }
        message
    }

    /// The message if it contains all `words`, which have to be lowercase.
    fn matching(&self, words: &[String]) -> Option<Self> {
        let text = self.text.to_lowercase();
        let found: Option<Vec<_>> = words.iter().map(|word| text.find(word)).collect();
        Some(self.excerpt(found?.first().copied()?))
    }
}

/// The last of the `messages` that fit on a page next to `size` other bytes, oldest first.
fn latest(messages: impl DoubleEndedIterator<Item = Message>, mut size: usize) -> Vec<Message> {
    let fitting = messages.rev().take_while(|message| {
        size += json(message).len();
        size <= PAGE_BYTES
    });
    let mut latest: Vec<_> = fitting.collect();
    latest.reverse();
    latest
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
        for message in self.unread(name, after).map(|m| m.excerpt(0)) {
            size += json(&message).len();
            if let Some(last) = page.messages.last()
                && size > PAGE_BYTES
            {
                page.last_id = last.id;
                page.more = true;
                break;
            }
            page.messages.push(message);
        }
        page
    }

    /// What a newcomer needs: the first message, which usually is the briefing, and the latest.
    fn catch_up(&self) -> Vec<Message> {
        let mut messages = self.messages.iter().map(|m| m.excerpt(0));
        let mut selected: Vec<_> = messages.next().into_iter().collect();
        selected.extend(latest(messages, json(&selected).len()));
        selected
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
struct Board {
    channels: Arc<watch::Sender<HashMap<String, Channel>>>,
    /// Whether to print every message to stdout.
    log: bool,
}

/// A line of the log. As JSON, a text with line breaks cannot pass for several messages.
#[derive(Serialize)]
struct Logged<'a> {
    channel: &'a str,
    #[serde(flatten)]
    message: &'a Message,
}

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
    messages: Vec<Message>,
    /// What was left out between the first message and the others.
    #[serde(skip_serializing_if = "Option::is_none")]
    skipped: Option<String>,
    last_id: usize,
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
    /// The `last_id` you have read up to, first from join, then from your previous wait.
    after: usize,
    /// How long to wait. Default 50. Stay below 300, where some clients abort the call. After an
    /// aborted wait, retry with the same `after`.
    timeout_seconds: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
struct ReadParams {
    channel: String,
    /// Your name, as returned by join.
    name: String,
    /// The message to read.
    id: usize,
}

#[derive(Deserialize, JsonSchema)]
struct SearchParams {
    channel: String,
    /// Your name, as returned by join.
    name: String,
    /// One or two words. Finds messages that contain all of them, in upper or lower case.
    query: String,
}

#[derive(Serialize)]
struct Found {
    messages: Vec<Message>,
    /// How many older matches were left out.
    older: usize,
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
            "\"{name}\" is not in channel \"{channel}\". Call join."
        ));
        self.channels.send_if_modified(|channels| {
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
        let mut updates = self.channels.subscribe();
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
    /// Join a channel. Do this once, before anything else. Returns your final `name`, which
    /// differs from the requested one if that was taken, whether you `created` the channel
    /// (unexpected? Then the channel name is probably wrong), and its members. To catch up, you get
    /// the first and the latest messages.
    #[tool]
    async fn join(&self, Parameters(p): Parameters<JoinParams>) -> Result<String, String> {
        if p.channel.trim().is_empty() || p.name.trim().is_empty() {
            return Err("channel and name must not be empty".into());
        }
        let mut joined = None;
        self.channels.send_modify(|channels| {
            let created = !channels.contains_key(&p.channel);
            let channel = channels.entry(p.channel).or_default();
            let mut name = p.name.clone();
            let mut n = 2;
            while channel.members.contains_key(&name) {
                name = format!("{}-{n}", p.name);
                n += 1;
            }
            channel.members.insert(name.clone(), Instant::now());
            let messages = channel.catch_up();
            let skipped = channel.messages.len() - messages.len();
            joined = Some(Joined {
                name,
                created,
                members: channel.members(),
                skipped: (skipped > 0).then(|| {
                    format!(
                        "Messages 2 to {} are not shown. If you miss something, use search.",
                        skipped + 1
                    )
                }),
                messages,
                last_id: channel.messages.len(),
            });
        });
        Ok(json(&joined.expect("send_modify runs its closure")))
    }

    /// Send a message to everyone in the channel. Pass `after` if it depends on what you have
    /// read, for example when you claim a task or answer someone. `posted: false` means that others
    /// have written since `after`: read `unread`, then decide what to send.
    #[tool]
    async fn send(&self, Parameters(p): Parameters<SendParams>) -> Result<String, String> {
        if p.text.len() > MESSAGE_BYTES {
            return Err(format!(
                "text is {} bytes, the limit is {MESSAGE_BYTES}. Split it, or share a file path.",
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
            let message = Message {
                id: channel.messages.len() + 1,
                from: p.name.clone(),
                text: p.text,
                full_bytes: None,
            };
            if self.log {
                let line = json(&Logged {
                    channel: &p.channel,
                    message: &message,
                });
                // Unlike println, this does not panic if nobody reads stdout anymore.
                let _ = writeln!(std::io::stdout(), "{line}");
            }
            channel.messages.push(message);
            (
                json(&Sent {
                    posted: true,
                    unread: None,
                }),
                true,
            )
        })
    }

    /// Search everything that was ever written in the channel, for example what join skipped. You
    /// get the latest matches; if there are too many `older` ones, use a more specific query.
    #[tool(annotations(read_only_hint = true))]
    async fn search(&self, Parameters(p): Parameters<SearchParams>) -> Result<String, String> {
        let query = p.query.to_lowercase();
        let words: Vec<_> = query.split_whitespace().map(String::from).collect();
        if words.is_empty() {
            return Err("query must not be empty".into());
        }
        self.enter(&p.channel, &p.name, 0, |channel| {
            let matches = channel.messages.iter().filter_map(|m| m.matching(&words));
            let matches: Vec<_> = matches.collect();
            let total = matches.len();
            let messages = latest(matches.into_iter(), 0);
            let older = total - messages.len();
            (json(&Found { messages, older }), false)
        })
    }

    /// Read the full text of a message. Only needed if it has `full_bytes`: then the `text` you got
    /// is just an excerpt. Skip it if the message does not concern you.
    #[tool(annotations(read_only_hint = true))]
    async fn read(&self, Parameters(p): Parameters<ReadParams>) -> Result<String, String> {
        self.enter(&p.channel, &p.name, 0, |channel| {
            let message = p.id.checked_sub(1).and_then(|i| channel.messages.get(i));
            (message.map(json), false)
        })?
        .ok_or_else(|| format!("there is no message {}", p.id))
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
    let log = std::env::var("BOARD_LOG").unwrap_or_default();
    let board = Board {
        log: !matches!(log.as_str(), "" | "0" | "false"),
        ..Board::default()
    };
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

    async fn join(board: &Board, name: &str) -> Value {
        let params = JoinParams {
            channel: "c".into(),
            name: name.into(),
        };
        serde_json::from_str(&board.join(Parameters(params)).await.unwrap()).unwrap()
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
        let first = join(&board, "a").await;
        assert_eq!(
            (&first["name"], &first["last_id"]),
            (&json!("a"), &json!(0))
        );
        send(&board, "a", "one", None).await.unwrap();

        // Late joiners are caught up, and a taken name is made unique.
        let late = join(&board, "a").await;
        assert_eq!(
            (&late["name"], &late["last_id"]),
            (&json!("a-2"), &json!(1))
        );
        let one = json!([{"id": 1, "from": "a", "text": "one"}]);
        assert_eq!((&late["messages"], &late["skipped"]), (&one, &Value::Null));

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
    async fn catching_up_is_short_and_waiting_is_complete() {
        let board = Board::default();
        join(&board, "a").await;
        for i in 1..=40 {
            send(&board, "a", &format!("{i} {}", "x".repeat(500)), None)
                .await
                .unwrap();
        }
        let late = join(&board, "b").await;
        let ids = |messages: &Value| -> Vec<u64> {
            let messages = messages.as_array().unwrap().iter();
            messages.map(|m| m["id"].as_u64().unwrap()).collect()
        };
        assert_eq!(
            ids(&late["messages"]),
            [1, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40]
        );
        let skipped = late["skipped"].as_str().unwrap();
        assert!(skipped.starts_with("Messages 2 to 30 are not shown."));
        assert_eq!(late["last_id"], 40);

        // The skipped messages can be read page by page, each exactly once.
        let (mut seen, mut after) = (vec![], 1);
        loop {
            let page = wait(&board, "b", after).await.page;
            assert!(json(&page).len() < PAGE_BYTES + 100);
            seen.extend(page.messages.iter().map(|m| m.id));
            after = page.last_id;
            if !page.more {
                break;
            }
        }
        assert_eq!((seen, after), ((2..=40).collect(), 40));
    }

    #[tokio::test]
    async fn search_finds_words_anywhere() {
        let board = Board::default();
        join(&board, "a").await;
        let (before, behind) = ("ä".repeat(2_000), "x".repeat(2_000));
        let long = format!("{before} The Übergabe is on SUNDAY. {behind}");
        for text in ["Sunday works for me", &long, "monday", "x"] {
            send(&board, "a", text, None).await.unwrap();
        }
        let search = async |query: &str| -> Value {
            let (channel, name, query) = ("c".into(), "a".into(), query.into());
            let params = SearchParams {
                channel,
                name,
                query,
            };
            serde_json::from_str(&board.search(Parameters(params)).await.unwrap()).unwrap()
        };
        let found = search("sunday").await;
        assert_eq!(found["messages"][0]["text"], "Sunday works for me");
        // Of a long message, only the part around the match is returned.
        let excerpt = found["messages"][1]["text"].as_str().unwrap();
        assert!(excerpt.contains("The Übergabe is on SUNDAY.") && excerpt.len() <= PREVIEW_BYTES);
        assert_eq!(search("übergabe Sunday").await["messages"][0]["id"], 2);
        assert_eq!(
            search("sunday monday").await,
            json!({"messages": [], "older": 0})
        );

        for _ in 0..50 {
            send(&board, "a", &format!("again {}", "y".repeat(400)), None)
                .await
                .unwrap();
        }
        let many = search("again").await;
        let shown = many["messages"].as_array().unwrap();
        assert_eq!(shown.last().unwrap()["id"], 54);
        assert_eq!(shown.len() as u64 + many["older"].as_u64().unwrap(), 50);
    }

    #[tokio::test]
    async fn long_messages_are_previewed() {
        let board = Board::default();
        join(&board, "a").await;
        join(&board, "b").await;
        // The preview must not split the two-byte character at its end.
        let long = format!("x{}", "ä".repeat(3_000));
        send(&board, "a", &long, None).await.unwrap();
        let page = wait(&board, "b", 0).await.page;
        assert_eq!(page.messages[0].text, long[..499]);
        assert_eq!(page.messages[0].full_bytes, Some(6_001));

        let read = async |id| {
            let (channel, name) = ("c".into(), "b".into());
            board
                .read(Parameters(ReadParams { channel, name, id }))
                .await
        };
        let full: Value = serde_json::from_str(&read(1).await.unwrap()).unwrap();
        assert_eq!(full, json!({"id": 1, "from": "a", "text": long}));
        assert!(read(0).await.is_err() && read(2).await.is_err());
        let too_long = "x".repeat(MESSAGE_BYTES + 1);
        assert!(send(&board, "a", &too_long, None).await.is_none());
    }
}
