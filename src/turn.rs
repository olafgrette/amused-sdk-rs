//! Follow a single acknowledged send on a Muse side chat or the main chat.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde_json::Value;
use tokio::task::JoinHandle;
use tokio::time::{timeout_at, Instant};

use crate::chat::{self, ChatAck, ChatError, ChatSendError, ChatSubscription};
use crate::{Client, MediaDestination};

// Match the pinned MuseTurn's quiet interval and resource limits.
const REPLY_QUIET: Duration = Duration::from_secs(3);
const MAX_MESSAGES: usize = 32;
const MAX_TEXT_BYTES: usize = 64 * 1024;
const MAX_ID_BYTES: usize = 512;
const MAX_OTHER_IDS: usize = 256;

/// Error starting or following a tracked send.
#[derive(Debug, thiserror::Error)]
pub enum ChatTurnError {
    #[error(transparent)]
    Chat(#[from] ChatError),
    #[error(transparent)]
    Send(ChatSendError),
    #[error("chat turn deadline expired")]
    Timeout,
    #[error("chat turn timeout exceeds the clock range")]
    InvalidTimeout,
    #[error("chat turn exceeded its limit on {0}")]
    Limit(&'static str),
    #[error("chat reply follower stopped: {0}")]
    Follower(#[from] tokio::task::JoinError),
}

impl From<ChatSendError> for ChatTurnError {
    fn from(error: ChatSendError) -> Self {
        match error {
            ChatSendError::SubscriptionEnded(end) => Self::Chat(end),
            other => Self::Send(other),
        }
    }
}

/// Text from the correlated assistant messages, in their first-seen order.
#[derive(Debug, PartialEq, Eq)]
pub struct ChatReply {
    pub text: String,
    pub message_ids: Vec<String>,
}

/// Accepted send with an independently observable reply. Dropping the handle
/// or cancelling its `wait` future stops the follower and releases its subscription.
#[must_use = "dropping the turn stops following its reply"]
#[derive(Debug)]
pub struct ChatTurn {
    pub ack: ChatAck,
    follower: JoinHandle<Result<ChatReply, ChatTurnError>>,
}

impl ChatTurn {
    /// Await the reply under the original send deadline. After the task ends,
    /// a persisted final row takes precedence over completed streaming text.
    /// In its absence the follower waits for three seconds of quiet.
    /// A foreign parent on an already accepted assistant ID ends the wait
    /// with [`ChatError::InvalidResponse`].
    pub async fn wait(mut self) -> Result<ChatReply, ChatTurnError> {
        (&mut self.follower).await?
    }
}

impl Drop for ChatTurn {
    fn drop(&mut self) {
        self.follower.abort();
    }
}

impl Client {
    /// Start a turn on a side chat. See [`Client::start_chat_turn`].
    pub async fn send_chat_turn(
        &self,
        session_id: &str,
        text: &str,
        timeout: Duration,
    ) -> Result<ChatTurn, ChatTurnError> {
        self.start_chat_turn(
            &MediaDestination::SideChat(session_id.to_owned()),
            text,
            timeout,
        )
        .await
    }

    /// Send once and return as soon as Muse acknowledges the destination.
    ///
    /// On the main chat or an existing side chat, the ready subscription queues
    /// early events until the acknowledgement identifies the user message.
    /// A fresh side chat begins with the send. Its first reply can arrive
    /// before the subscription opens. On a shared chat, events of other
    /// sessions are dropped once the acknowledgement names this turn's session.
    /// The deadline covers lookup, readiness, acknowledgement, and reply.
    /// If excluded assistant IDs exceed the history limit (256 IDs, 512 bytes
    /// per ID), a new reply must name the user message or an existing reply.
    /// Cancelling while the send is in flight can leave its outcome unknown.
    /// The SDK never resubmits the message.
    pub async fn start_chat_turn(
        &self,
        to: &MediaDestination,
        text: &str,
        timeout: Duration,
    ) -> Result<ChatTurn, ChatTurnError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(ChatTurnError::InvalidTimeout)?;
        let key = self
            .check_chat_turn(to, text)
            .map_err(|error| match error {
                ChatError::Client(usage @ crate::Error::Usage(_)) => {
                    ChatTurnError::Send(ChatSendError::NotSent(usage))
                }
                other => ChatTurnError::Chat(other),
            })?;
        // The main chat always exists.
        let exists = key == chat::MAIN || self.lookup_side_chat_until(key, deadline).await?;
        let subscription = if exists {
            let ready = self.subscribe_chat_until(key, deadline).await?;
            ready.check_open()?;
            Some(ready)
        } else {
            None
        };
        let ack = self
            .send_chat_text_until(key, text, deadline, subscription.as_ref())
            .await?;
        let mut state = TurnState::new(&ack, !exists);
        let client = self.clone();
        let key = key.to_owned();
        let follower = tokio::spawn(async move {
            let mut subscription = match subscription {
                Some(ready) => ready,
                None => client.subscribe_chat_until(&key, deadline).await?,
            };
            state.follow(&mut subscription, deadline).await
        });
        Ok(ChatTurn { ack, follower })
    }
}

struct Message {
    id: String,
    text: String,
    done: bool,
    persisted: bool,
}

#[derive(PartialEq, Eq)]
enum Exclusion {
    Unanchored,
    ForeignParent,
}

struct TurnState {
    session_id: String,
    user_id: String,
    user_alias: Option<String>,
    after_user: bool,
    fresh: bool,
    last_row_seq: u64,
    last_live_seq: u64,
    messages: Vec<Message>,
    excluded: HashMap<String, Exclusion>,
    require_parent: bool,
    running_tasks: HashSet<String>,
    busy: bool,
    finished: bool,
    last_activity: Instant,
}

impl TurnState {
    fn new(ack: &ChatAck, fresh: bool) -> Self {
        Self {
            session_id: ack.session_id.clone(),
            user_id: ack.message_id.clone(),
            user_alias: ack.reply_to_message_id.clone(),
            after_user: fresh,
            fresh,
            last_row_seq: 0,
            last_live_seq: 0,
            messages: Vec::new(),
            excluded: HashMap::new(),
            require_parent: false,
            running_tasks: HashSet::new(),
            busy: false,
            finished: false,
            last_activity: Instant::now(),
        }
    }

    async fn follow(
        &mut self,
        sub: &mut ChatSubscription,
        deadline: Instant,
    ) -> Result<ChatReply, ChatTurnError> {
        loop {
            // The SDK applies the whole pre-ACK batch before testing completion:
            // a corrected row may already follow a terminal status. Snapshot the
            // count so a live producer cannot extend this drain.
            let (count, _) = sub.buffered_events()?;
            for _ in 0..count {
                if Instant::now() >= deadline {
                    return Err(ChatTurnError::Timeout);
                }
                self.feed(&sub.next_event().await?)?;
            }
            // Lossless EOF follows all queued frames. Overflow invalidates the
            // prefix immediately. Check again for either while draining.
            let (remaining, end) = sub.buffered_events()?;
            let now = Instant::now();
            if now >= deadline {
                return Err(ChatTurnError::Timeout);
            }
            if remaining > 0 {
                continue;
            }
            let mut wake = deadline;
            if !self.busy
                && self.running_tasks.is_empty()
                && self.messages.iter().all(|m| m.done)
                && self.messages.iter().any(|m| !m.text.trim().is_empty())
            {
                let quiet_at = self.last_activity + REPLY_QUIET;
                // delta.message_done closes the live stream for a message.
                // The persisted row can still correct its text after task end.
                let persisted = self.messages.iter().all(|m| m.persisted);
                if (self.finished && persisted) || (end.is_none() && now >= quiet_at) {
                    let text = self
                        .messages
                        .iter()
                        .map(|m| m.text.trim())
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    let message_ids = self.messages.drain(..).map(|m| m.id).collect();
                    return Ok(ChatReply { text, message_ids });
                }
                wake = deadline.min(quiet_at);
            }
            if let Some(end) = end {
                return Err(end.into());
            }
            if let Ok(event) = timeout_at(wake, sub.next_event()).await {
                self.feed(&event?)?;
            }
        }
    }

    fn is_user(&self, id: &str) -> bool {
        id == self.user_id || Some(id) == self.user_alias.as_deref()
    }

    fn exclude(&mut self, id: &str, reason: Exclusion) {
        if let Some(prior) = self.excluded.get_mut(id) {
            if reason == Exclusion::ForeignParent {
                *prior = reason;
            }
        } else if self.excluded.len() < MAX_OTHER_IDS && id.len() <= MAX_ID_BYTES {
            self.excluded.insert(id.to_owned(), reason);
        } else {
            // An unrecorded ID could reappear after the next user row.
            self.require_parent = true;
        }
    }

    fn feed(&mut self, event: &Value) -> Result<(), ChatTurnError> {
        let payload = &event["payload"];
        if event["type"] != "event" || !payload.is_object() {
            return Ok(());
        }
        let session = field(payload, "session_id").or_else(|| field(event, "session_id"));
        if session.is_some_and(|id| id != self.session_id) || (self.fresh && session.is_none()) {
            return Ok(());
        }
        let Some(name) = field(event, "event") else {
            return Ok(());
        };
        // Persisted message rows and live deltas/statuses have independent counters.
        let last = if matches!(name, "message.user" | "message.assistant") {
            &mut self.last_row_seq
        } else {
            &mut self.last_live_seq
        };
        if let Some(seq) = event["seq"].as_u64() {
            if seq <= *last {
                return Ok(());
            }
            *last = seq;
        } else if event["seq"].is_i64() {
            return Ok(());
        }
        let id = field(payload, "message_id")
            .or_else(|| field(event, "message_id"))
            .or_else(|| field(payload, "id"));
        if name == "message.user" {
            self.after_user = id.is_some_and(|id| self.is_user(id));
            return Ok(());
        }
        let parent =
            field(payload, "reply_to_message_id").or_else(|| field(payload, "parent_message_id"));
        let linked =
            parent.is_some_and(|p| self.is_user(p) || self.messages.iter().any(|m| m.id == p));
        let index = self.messages.iter().position(|m| Some(m.id.as_str()) == id);
        let anchored = self.after_user && (!self.require_parent || id.is_none());
        let routed = anchored || linked || index.is_some();
        match name {
            "agent.status" | "task.status"
                if routed
                    && (parent.is_none() || linked)
                    && !id.is_some_and(|id| self.excluded.contains_key(id)) =>
            {
                self.status(name, payload, linked || index.is_some())?;
            }
            "delta.message_start"
            | "delta.text_append"
            | "delta.message_done"
            | "message.assistant" => {
                let Some(id) = id else { return Ok(()) };
                if payload["role"] == "user" {
                    return Ok(());
                }
                // Self-parent deltas usually follow a parentless message_start.
                // A fresh thread can miss that start in the first-send gap.
                let self_parent = parent == Some(id);
                if parent.is_some() && !self_parent && !linked {
                    if index.is_some() {
                        return Err(ChatError::InvalidResponse(
                            "conflicting parent for a tracked assistant message",
                        )
                        .into());
                    }
                    self.exclude(id, Exclusion::ForeignParent);
                    return Ok(());
                }
                if !routed || (self_parent && !self.fresh && index.is_none()) {
                    self.exclude(id, Exclusion::Unanchored);
                    return Ok(());
                }
                if let Some(reason) = self.excluded.get(id) {
                    // A start can precede its user row. A linked final delta
                    // or saved row can then establish the reply's owner.
                    if *reason == Exclusion::ForeignParent
                        || !matches!(name, "delta.message_done" | "message.assistant")
                        || !linked
                        || self_parent
                    {
                        return Ok(());
                    }
                    self.excluded.remove(id);
                }
                let message = match index {
                    Some(i) => &mut self.messages[i],
                    None => {
                        if self.messages.len() == MAX_MESSAGES {
                            return Err(ChatTurnError::Limit("assistant messages"));
                        }
                        check_id(id)?;
                        self.messages.push(Message {
                            id: id.to_owned(),
                            text: String::new(),
                            done: false,
                            persisted: false,
                        });
                        self.messages.last_mut().unwrap()
                    }
                };
                message.update(name, payload)?;
                self.last_activity = Instant::now();
            }
            _ => (),
        }
        Ok(())
    }

    fn status(&mut self, name: &str, payload: &Value, linked: bool) -> Result<(), ChatTurnError> {
        let status = payload["status"].as_str();
        if let ("task.status", Some(status)) = (name, status) {
            let ending = terminal(status);
            if self.fresh {
                let id = field(payload, "task_id");
                // A first subscription can replay a terminal status. Require
                // its task start or an explicit link before it can end a turn.
                if ending && !linked && !id.is_some_and(|id| self.running_tasks.contains(id)) {
                    return Ok(());
                }
                match (status, id) {
                    ("running", Some(id)) => {
                        remember(&mut self.running_tasks, id, "running task IDs")?
                    }
                    (_, Some(id)) if ending => {
                        self.running_tasks.remove(id);
                    }
                    _ => (),
                }
            }
            self.finished = ending;
        }
        if let Some(activity) = payload["activity_code"].as_str() {
            self.busy = !matches!(activity, "" | "online" | "idle") && !terminal(activity);
        } else if let Some(status) = status {
            self.busy = !matches!(status, "" | "idle") && !terminal(status);
        }
        if name == "task.status" && self.finished {
            self.busy = false;
        }
        self.last_activity = Instant::now();
        Ok(())
    }
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str().filter(|s| !s.is_empty())
}

fn terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "failed" | "errored" | "cancelled" | "canceled"
    )
}

fn check_id(id: &str) -> Result<(), ChatTurnError> {
    if id.len() > MAX_ID_BYTES {
        return Err(ChatTurnError::Limit("identifier bytes"));
    }
    Ok(())
}

fn remember(ids: &mut HashSet<String>, id: &str, kind: &'static str) -> Result<(), ChatTurnError> {
    check_id(id)?;
    if !ids.contains(id) {
        if ids.len() == MAX_OTHER_IDS {
            return Err(ChatTurnError::Limit(kind));
        }
        ids.insert(id.to_owned());
    }
    Ok(())
}

impl Message {
    fn update(&mut self, name: &str, payload: &Value) -> Result<(), ChatTurnError> {
        match name {
            "delta.text_append" if !self.done => {
                if let Some(delta) = payload["text"].as_str() {
                    append_text(&mut self.text, delta)?;
                }
            }
            "delta.message_done" | "message.assistant" => {
                let ready_row =
                    name == "message.assistant" && payload["display_text_ready"] != false;
                // Once persisted, only another ready row can supersede it.
                // Keep finished delta text while an interim row is being written.
                if !ready_row && (self.persisted || (self.done && name == "message.assistant")) {
                    return Ok(());
                }
                let transcript = &payload["transcript"];
                let replacement = if let Some(text) = payload["display_text"]
                    .as_str()
                    .or_else(|| transcript.as_str())
                {
                    self.text.clear();
                    append_text(&mut self.text, text)?;
                    true
                } else if let Some(text) = transcript_text(transcript, &self.id)? {
                    self.text = text;
                    true
                } else if let Some(text) = payload["content"].as_str() {
                    self.text.clear();
                    append_text(&mut self.text, text)?;
                    true
                } else {
                    false
                };
                self.done |= name == "delta.message_done" || ready_row;
                self.persisted |= ready_row && replacement;
            }
            _ => {}
        }
        Ok(())
    }
}

fn append_text(out: &mut String, text: &str) -> Result<(), ChatTurnError> {
    for ch in text
        .chars()
        .filter(|ch| !ch.is_control() || matches!(ch, '\t' | '\n'))
    {
        if out.len() + ch.len_utf8() > MAX_TEXT_BYTES {
            return Err(ChatTurnError::Limit("reply text bytes"));
        }
        out.push(ch);
    }
    Ok(())
}

fn transcript_text(transcript: &Value, id: &str) -> Result<Option<String>, ChatTurnError> {
    let content = transcript["messages"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .rev()
                .find(|m| m["role"] == "assistant" && m["id"] == id)
        })
        .and_then(|m| m["content"].as_array());
    let Some(parts) = content else {
        return Ok(None);
    };
    let mut text = String::new();
    for (i, part) in parts
        .iter()
        .filter(|p| p["type"] == "text")
        .filter_map(|p| p["text"].as_str())
        .enumerate()
    {
        if i > 0 {
            append_text(&mut text, "\n")?;
        }
        append_text(&mut text, part)?;
    }
    Ok((!text.is_empty()).then_some(text))
}
