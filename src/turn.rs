//! Follow a single acknowledged send on a Muse side chat or the main chat.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{timeout_at, Instant};

use crate::chat::{self, ChatAck, ChatError, ChatSendError, ChatSubscription};
use crate::{Client, Error, MediaDestination};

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

/// Where one attributed assistant message stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageState {
    /// Live text is still arriving.
    Streaming,
    /// The live stream ended. A saved row can still replace the text.
    Done,
    /// A display-ready saved row replaced the text.
    Final,
    /// The message began before a fresh side chat's subscription opened.
    /// Its text stays empty until a full-text replacement arrives.
    Withheld,
    /// A later event linked the message to another user message. The turn
    /// ends with [`TurnEnd::Failed`]; remove the message.
    Retracted,
}

/// Snapshot of one assistant message attributed to the turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyMessage {
    pub id: String,
    /// Starts at 1 and increases by one with each change to this message.
    pub rev: u64,
    /// Full current text. A full-text replacement keeps the message ID.
    pub text: String,
    pub state: MessageState,
    /// True on a side chat the turn created, or when a parent link reaches
    /// the acknowledged user message. False when only event order on a
    /// shared chat attributes the message to this turn.
    pub bound: bool,
}

/// How a turn ended.
#[derive(Debug, Clone)]
pub enum TurnEnd {
    /// The reply is complete. [`ChatTurn::wait`] returns its text.
    Completed,
    /// The subscription ended or failed before the reply was complete.
    Interrupted(ChatError),
    /// The deadline expired. On a side chat the turn created, the reply may
    /// have finished before the subscription opened.
    TimedOut { gap_possible: bool },
    /// Muse finished while a message was still [`MessageState::Withheld`].
    Incomplete,
    /// A protocol, attribution or limit error ended the turn.
    Failed(String),
}

/// The turn's attributed messages in first-seen order and, once it has
/// ended, its result.
#[derive(Debug, Clone, Default)]
pub struct TurnView {
    pub messages: Vec<ReplyMessage>,
    pub end: Option<TurnEnd>,
}

/// Latest-value view of a turn. The follower never waits for a reader, so a
/// slow reader skips intermediate views. The last view carries the result.
#[derive(Debug, Clone)]
pub struct ReplyUpdates(watch::Receiver<TurnView>);

impl ReplyUpdates {
    /// The latest view, without waiting.
    pub fn current(&self) -> TurnView {
        self.0.borrow().clone()
    }

    /// Wait for a view this receiver has not returned yet. The view with
    /// `end` set is the last one; a later call returns `None` once the
    /// follower has stopped, or at once if the turn was dropped first.
    pub async fn changed(&mut self) -> Option<TurnView> {
        self.0.changed().await.ok()?;
        Some(self.0.borrow_and_update().clone())
    }
}

/// Accepted send with an independently observable reply. Dropping the handle
/// or cancelling its `wait` future stops the follower and releases its subscription.
#[must_use = "dropping the turn stops following its reply"]
#[derive(Debug)]
pub struct ChatTurn {
    pub ack: ChatAck,
    follower: JoinHandle<Result<ChatReply, ChatTurnError>>,
    updates: watch::Receiver<TurnView>,
}

impl ChatTurn {
    /// Follow the attributed messages as they change. Every view follows the
    /// acknowledgement in `ack`.
    pub fn updates(&self) -> ReplyUpdates {
        ReplyUpdates(self.updates.clone())
    }

    /// Await the reply under the original send deadline. After the task ends,
    /// a persisted final row takes precedence over completed streaming text.
    /// In its absence the follower waits for three seconds of quiet.
    /// A foreign parent on an already accepted assistant ID ends the wait
    /// with [`ChatError::InvalidResponse`]. So does a finished turn whose
    /// text began before a fresh side chat's subscription opened and never
    /// received a full-text replacement.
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
        let (updates_tx, updates) = watch::channel(TurnView::default());
        let mut state = TurnState::new(&ack, !exists, updates_tx);
        let client = self.clone();
        let key = key.to_owned();
        let follower = tokio::spawn(async move {
            let subscription = match subscription {
                Some(ready) => Ok(ready),
                None => client.subscribe_chat_until(&key, deadline).await,
            };
            let result = match subscription {
                Ok(mut subscription) => state.follow(&mut subscription, deadline).await,
                Err(error) => Err(error.into()),
            };
            state.end(&result);
            result
        });
        Ok(ChatTurn {
            ack,
            follower,
            updates,
        })
    }
}

struct Message {
    id: String,
    text: String,
    done: bool,
    persisted: bool,
    rev: u64,
    bound: bool,
    // True until the message's start or a full-text replacement shows that
    // `text` holds the whole message. Only a fresh side chat can lose a start.
    withheld: bool,
    retracted: bool,
    // The tracked message whose link admitted or attributed this one. A
    // retraction of that message also retracts this one, unless a later
    // event linked this message directly to the user message.
    via: Option<String>,
    direct: bool,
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
    updates: watch::Sender<TurnView>,
    incomplete: bool,
}

impl TurnState {
    fn new(ack: &ChatAck, fresh: bool, updates: watch::Sender<TurnView>) -> Self {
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
            updates,
            incomplete: false,
        }
    }

    /// Copy changed messages into the published view. Messages are never
    /// removed, so each keeps its position. A message whose first event
    /// failed a limit check has revision 0 and is never published.
    fn publish(&self) {
        let messages = &self.messages;
        self.updates.send_if_modified(|view| {
            let mut modified = false;
            let published = messages.iter().take_while(|m| m.rev > 0);
            for (i, message) in published.enumerate() {
                match view.messages.get_mut(i) {
                    Some(seen) if seen.rev == message.rev => {}
                    Some(seen) => {
                        *seen = message.snapshot();
                        modified = true;
                    }
                    None => {
                        view.messages.push(message.snapshot());
                        modified = true;
                    }
                }
            }
            modified
        });
    }

    /// Publish the last messages and the result in one final view.
    fn end(&self, result: &Result<ChatReply, ChatTurnError>) {
        self.publish();
        let end = match result {
            Ok(_) => TurnEnd::Completed,
            Err(_) if self.incomplete => TurnEnd::Incomplete,
            Err(
                ChatTurnError::Timeout | ChatTurnError::Chat(ChatError::Client(Error::Timeout)),
            ) => TurnEnd::TimedOut {
                gap_possible: self.fresh,
            },
            Err(error @ ChatTurnError::Chat(ChatError::InvalidResponse(_))) => {
                TurnEnd::Failed(error.to_string())
            }
            Err(ChatTurnError::Chat(error)) => TurnEnd::Interrupted(error.clone()),
            Err(error) => TurnEnd::Failed(error.to_string()),
        };
        self.updates.send_modify(|view| view.end = Some(end));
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
            // Publish once per drained batch, so a burst that never lets the
            // queue empty still shows progress. Completion waits for the drain.
            self.publish();
            if remaining > 0 {
                continue;
            }
            let mut wake = deadline;
            // A withheld message ends the turn as Incomplete even without text.
            if !self.busy
                && self.running_tasks.is_empty()
                && self.messages.iter().all(|m| m.done)
                && self
                    .messages
                    .iter()
                    .any(|m| m.withheld || !m.text.trim().is_empty())
            {
                let quiet_at = self.last_activity + REPLY_QUIET;
                // delta.message_done closes the live stream for a message.
                // The persisted row can still correct its text after task end.
                let persisted = self.messages.iter().all(|m| m.persisted);
                if (self.finished && persisted) || (end.is_none() && now >= quiet_at) {
                    if self.messages.iter().any(|m| m.withheld) {
                        self.incomplete = true;
                        return Err(ChatError::InvalidResponse(
                            "assistant text began before the subscription opened",
                        )
                        .into());
                    }
                    let text = self
                        .messages
                        .iter()
                        .map(|m| m.text.trim())
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    let message_ids = self.messages.iter().map(|m| m.id.clone()).collect();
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
        // A status's `id` names its task, never a message.
        let status_event = matches!(name, "agent.status" | "task.status");
        let id = field(payload, "message_id")
            .or_else(|| field(event, "message_id"))
            .or_else(|| field(payload, "id").filter(|_| !status_event));
        if name == "message.user" {
            self.after_user = id.is_some_and(|id| self.is_user(id));
            return Ok(());
        }
        let parent =
            field(payload, "reply_to_message_id").or_else(|| field(payload, "parent_message_id"));
        let linked =
            parent.is_some_and(|p| self.is_user(p) || self.messages.iter().any(|m| m.id == p));
        let index = self.messages.iter().position(|m| Some(m.id.as_str()) == id);
        let user_parent = parent.is_some_and(|p| self.is_user(p));
        let proven = user_parent
            || parent.is_some_and(|p| self.messages.iter().any(|m| m.id == p && m.bound));
        let anchored = self.after_user && (!self.require_parent || id.is_none());
        let routed = anchored || linked || index.is_some();
        // An event about a tracked message that names another user message
        // disproves its attribution, whether it is a message or a status.
        if let (Some(i), Some(p)) = (index, parent) {
            if Some(p) != id && !linked && payload["role"] != "user" {
                return Err(self.retract(i));
            }
            // A status linking a tracked message to our user message proves
            // it on its own, as a direct message link does.
            if status_event && user_parent {
                let message = &mut self.messages[i];
                message.via = None;
                message.direct = true;
                if !message.bound {
                    message.bound = true;
                    message.rev += 1;
                }
            }
        }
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
                            rev: 0,
                            bound: self.fresh,
                            withheld: self.fresh && name != "delta.message_start",
                            retracted: false,
                            via: None,
                            direct: false,
                        });
                        self.messages.last_mut().unwrap()
                    }
                };
                if let Some(p) = parent.filter(|p| *p != id && linked) {
                    if user_parent {
                        message.via = None;
                        message.direct = true;
                    } else if !message.direct && message.via.is_none() {
                        message.via = Some(p.to_owned());
                    }
                }
                let mut changed = message.rev == 0;
                if proven && !message.bound {
                    message.bound = true;
                    changed = true;
                }
                let state = message.state();
                let text_changed = message.update(name, payload)?;
                // Text hidden by `withheld` is not a published change.
                if changed || message.state() != state || (text_changed && !message.withheld) {
                    message.rev += 1;
                }
                self.last_activity = Instant::now();
            }
            _ => (),
        }
        Ok(())
    }

    /// Retract a tracked message and every message attributed through it.
    /// The final view publishes the retractions with the failure.
    fn retract(&mut self, index: usize) -> ChatTurnError {
        let mut gone = vec![self.messages[index].id.clone()];
        loop {
            let mut grew = false;
            for message in &mut self.messages {
                let disproved = gone.contains(&message.id)
                    || message.via.as_ref().is_some_and(|via| gone.contains(via));
                if disproved && !message.retracted {
                    message.retracted = true;
                    message.rev += 1;
                    if !gone.contains(&message.id) {
                        gone.push(message.id.clone());
                    }
                    grew = true;
                }
            }
            if !grew {
                break;
            }
        }
        ChatError::InvalidResponse("conflicting parent for a tracked assistant message").into()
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
    fn state(&self) -> MessageState {
        if self.retracted {
            MessageState::Retracted
        } else if self.withheld {
            MessageState::Withheld
        } else if self.persisted {
            MessageState::Final
        } else if self.done {
            MessageState::Done
        } else {
            MessageState::Streaming
        }
    }

    fn snapshot(&self) -> ReplyMessage {
        ReplyMessage {
            id: self.id.clone(),
            rev: self.rev,
            text: if self.withheld || self.retracted {
                String::new()
            } else {
                self.text.clone()
            },
            state: self.state(),
            bound: self.bound,
        }
    }

    /// Apply one message event and report whether its text or state changed.
    fn update(&mut self, name: &str, payload: &Value) -> Result<bool, ChatTurnError> {
        let before = (self.text.len(), self.done, self.persisted, self.withheld);
        let mut replaced = false;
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
                    return Ok(false);
                }
                let transcript = &payload["transcript"];
                let replacement = if let Some(text) = payload["display_text"]
                    .as_str()
                    .or_else(|| transcript.as_str())
                {
                    let mut next = String::new();
                    append_text(&mut next, text)?;
                    Some(next)
                } else if let Some(text) = transcript_text(transcript, &self.id)? {
                    Some(text)
                } else if let Some(text) = payload["content"].as_str() {
                    let mut next = String::new();
                    append_text(&mut next, text)?;
                    Some(next)
                } else {
                    None
                };
                if let Some(next) = &replacement {
                    replaced = *next != self.text;
                }
                if let Some(next) = replacement.as_ref().filter(|_| replaced) {
                    self.text.clone_from(next);
                }
                self.done |= name == "delta.message_done" || ready_row;
                self.persisted |= ready_row && replacement.is_some();
                // A draft row can hold partial text; only a done event or a
                // display-ready row shows that the message is whole.
                self.withheld &=
                    !(replacement.is_some() && (name == "delta.message_done" || ready_row));
            }
            _ => {}
        }
        let after = (self.text.len(), self.done, self.persisted, self.withheld);
        Ok(replaced || before != after)
    }
}

/// Append all of `text` or none of it, so a rejected event leaves the text
/// that was already published.
fn append_text(out: &mut String, text: &str) -> Result<(), ChatTurnError> {
    let kept = || {
        text.chars()
            .filter(|ch| !ch.is_control() || matches!(ch, '\t' | '\n'))
    };
    if out.len() + kept().map(char::len_utf8).sum::<usize>() > MAX_TEXT_BYTES {
        return Err(ChatTurnError::Limit("reply text bytes"));
    }
    out.extend(kept());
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
