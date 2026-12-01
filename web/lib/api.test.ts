// api.test.ts — URL / param / body building for the api.ts client, with
// fetch mocked. No live node is needed: every test drives a deferred
// promise so the request can be inspected before it resolves.

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ApiError,
  addPeer,
  addReminder,
  cancelReminder,
  cancelScheduledChannelMessage,
  clearReaction,
  createBroadcast,
  createGroup,
  deleteBroadcast,
  closeChannelPoll,
  editScheduledChannelMessage,
  deleteDraft,
  deleteTanDraft,
  editScheduledTanPost,
  eventsUrl,
  fetchTanMedia,
  fileUrl,
  forwardMessage,
  getAwayMessage,
  getBeacons,
  getBroadcasts,
  getChannelMessages,
  getChannelPins,
  getChannelScheduled,
  getChannelTopic,
  getDrafts,
  getGroupInviteStatus,
  getGroupMessages,
  getMessages,
  getOwnProfile,
  getQuietHours,
  getReminders,
  getTanDrafts,
  getTanLists,
  getTanThread,
  getTanTimeline,
  joinGroupViaLink,
  markRead,
  mintGroupInvite,
  pageFileUrl,
  publishTanPost,
  pinChannelMessage,
  postChannelPoll,
  reactToChannelMessage,
  reactToMessage,
  readFileAsDataUrl,
  revokeGroupInvites,
  saveTanDraft,
  closeDmPoll,
  deviceBundleUrl,
  editOutbox,
  getDevices,
  pairDevice,
  revokeDeviceOffer,
  saveDraft,
  renameBroadcast,
  sendBroadcast,
  scheduleChannelMessage,
  scheduleChannelPoll,
  scheduleTanPoll,
  scheduleTanPost,
  scheduleTanQuote,
  scheduleTanRepost,
  searchChannelMessages,
  sendChannelMessage,
  sendMessage,
  setAwayMessage,
  setChannelTopic,
  setDisappearingDefault,
  setGroupAnnouncements,
  setOwnProfile,
  setQuietHours,
  startBeacon,
  stopBeacon,
  tanMediaUrl,
  unpinChannelMessage,
  unvoteChannelPoll,
  unvoteDmPoll,
  unvoteGroupPoll,
  unvoteTanPoll,
  updateBeaconPosition,
  voteChannelPoll,
  voteDmPoll,
  voteTanPoll,
  wsUrl,
} from "./api";

interface Captured {
  url: string;
  init?: RequestInit;
}

let captured: Captured[] = [];
let nextJson: unknown = {};
let nextOk = true;
let nextStatus = 200;

function jsonResponse(body: unknown, ok = true, status = 200): Response {
  return {
    ok,
    status,
    text: async () => JSON.stringify(body),
  } as Response;
}

beforeEach(() => {
  captured = [];
  nextJson = {};
  nextOk = true;
  nextStatus = 200;
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string, init?: RequestInit) => {
      captured.push({ url, init });
      return jsonResponse(nextJson, nextOk, nextStatus);
    }),
  );
});

afterEach(() => {
  vi.unstubAllGlobals();
});

function bodyOf(call: number): Record<string, unknown> {
  return JSON.parse(String(captured[call]?.init?.body ?? "{}")) as Record<string, unknown>;
}

describe("GET endpoints", () => {
  it("fetches messages with a limit", async () => {
    nextJson = { messages: [] };
    await getMessages(50);
    expect(captured[0].url).toBe("/api/messages?limit=50");
    expect(captured[0].init?.headers).toEqual({ "Content-Type": "application/json" });
    expect(captured[0].init?.method).toBeUndefined();
  });

  it("fetches one group's history with include-ignored", async () => {
    nextJson = { messages: [] };
    await getGroupMessages("g".repeat(32));
    expect(captured[0].url).toBe(
      `/api/messages?group=${"g".repeat(32)}&include_ignored=1&limit=200`,
    );
  });

  it("builds the Tan timeline query (all / author / tag)", async () => {
    nextJson = { posts: [], count: 0 };
    await getTanTimeline({ limit: 10, all: true, author: "alice", tag: "mesh" });
    expect(captured[0].url).toBe("/api/tan/timeline?limit=10&all=1&author=alice&tag=mesh");
  });

  it("builds the Tan timeline query for a list", async () => {
    nextJson = { posts: [], count: 0 };
    await getTanTimeline({ list: "Mesh Core" });
    expect(captured[0].url).toBe("/api/tan/timeline?limit=30&list=Mesh%20Core");
  });

  it("lists Tan lists", async () => {
    nextJson = { lists: [{ name: "Friends", created_at: 1000, members: 2 }], count: 1 };
    const lists = await getTanLists();
    expect(captured[0].url).toBe("/api/tan/lists");
    expect(lists).toEqual([{ name: "Friends", created_at: 1000, members: 2 }]);
  });

  it("omits empty timeline params", async () => {
    nextJson = { posts: [], count: 0 };
    await getTanTimeline();
    expect(captured[0].url).toBe("/api/tan/timeline?limit=30");
  });

  it("encodes the thread ref", async () => {
    nextJson = { posts: [], count: 0 };
    await getTanThread("ab12 cd");
    expect(captured[0].url).toBe("/api/tan/thread?ref=ab12%20cd");
  });

  it("encodes the channel name", async () => {
    nextJson = { channel: "general", messages: [], count: 0 };
    await getChannelMessages("my channel", 5);
    expect(captured[0].url).toBe("/api/channels/messages?channel=my%20channel&limit=5");
  });

  it("lists scheduled channel messages, optionally filtered", async () => {
    nextJson = { scheduled: [], count: 0 };
    await getChannelScheduled("my channel");
    expect(captured[0].url).toBe("/api/channels/scheduled?channel=my%20channel");
    await getChannelScheduled();
    expect(captured[1].url).toBe("/api/channels/scheduled");
  });

  it("lists saved Tan drafts", async () => {
    const draft = { id: 1, text: "half-written", reply_to: "", expires_in: null };
    nextJson = { drafts: [draft], count: 1 };
    const drafts = await getTanDrafts();
    expect(captured[0].url).toBe("/api/tan/drafts");
    expect(drafts).toEqual([draft]);
  });

  it("lists message drafts", async () => {
    nextJson = {
      drafts: [{ kind: "peer", target: "ab".repeat(16), text: "hi", updated_at: 100, name: "alice" }],
      count: 1,
    };
    const drafts = await getDrafts();
    expect(captured[0].url).toBe("/api/drafts");
    expect(drafts).toHaveLength(1);
    expect(drafts[0].name).toBe("alice");
  });

  it("lists message reminders", async () => {
    nextJson = {
      reminders: [
        {
          id: "aa".repeat(8),
          message_id: "wire-1",
          kind: "peer",
          target: "ab".repeat(16),
          target_name: "alice",
          text: "hello",
          sender: "alice",
          due_at: 1700003600,
          created_at: 1700000000,
        },
      ],
      count: 1,
    };
    const reminders = await getReminders();
    expect(captured[0].url).toBe("/api/reminders");
    expect(reminders).toHaveLength(1);
    expect(reminders[0].target_name).toBe("alice");
  });

  it("posts a channel poll with question and options", async () => {
    nextJson = { ok: true, message: { hash: "p".repeat(64) } };
    const message = await postChannelPoll("general", "which day?", ["Saturday", "Sunday"]);
    expect(captured[0].url).toBe("/api/channels/poll");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      channel: "general",
      question: "which day?",
      options: ["Saturday", "Sunday"],
    });
    expect(message.hash).toBe("p".repeat(64));
  });

  it("votes on a channel poll by index", async () => {
    nextJson = { ok: true, message: { hash: "v".repeat(64) } };
    await voteChannelPoll("general", "p".repeat(64), 1);
    expect(captured[0].url).toBe("/api/channels/vote");
    expect(bodyOf(0)).toEqual({ channel: "general", poll: "p".repeat(64), option: 1 });
  });

  it("closes a channel poll", async () => {
    nextJson = { ok: true, message: { hash: "c".repeat(64) } };
    await closeChannelPoll("general", "p".repeat(64));
    expect(captured[0].url).toBe("/api/channels/close-poll");
    expect(bodyOf(0)).toEqual({ channel: "general", poll: "p".repeat(64) });
  });

  it("withdraws a channel poll vote", async () => {
    nextJson = { ok: true, message: { hash: "w".repeat(64) } };
    await unvoteChannelPoll("general", "p".repeat(64));
    expect(captured[0].url).toBe("/api/channels/unvote");
    expect(bodyOf(0)).toEqual({ channel: "general", poll: "p".repeat(64) });
  });

  it("fetches a channel topic by name", async () => {
    nextJson = { channel: "general", topic: null };
    await getChannelTopic("my channel");
    expect(captured[0].url).toBe("/api/channels/topic?channel=my%20channel");
  });

  it("fetches channel pins", async () => {
    nextJson = { channel: "general", pins: [], count: 0 };
    await getChannelPins("my channel");
    expect(captured[0].url).toBe("/api/channels/pins?channel=my%20channel");
  });

  it("builds the channel search query", async () => {
    nextJson = { channel: "general", query: "hello", messages: [], count: 0 };
    await searchChannelMessages("my channel", "hello world", 5);
    expect(captured[0].url).toBe(
      "/api/channels/search?channel=my%20channel&q=hello%20world&limit=5",
    );
  });

  it("reacts to a channel message by hash", async () => {
    nextJson = { ok: true, reaction: {} };
    await reactToChannelMessage("general", "ab12", "👍");
    expect(captured[0].url).toBe("/api/channels/react");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      channel: "general",
      target: "ab12",
      reaction: "👍",
    });
  });

  it("fetches the away message", async () => {
    nextJson = {
      enabled: false,
      message: "I'm away right now. I'll reply when I'm back.",
      since: null,
      replied_to: [],
      replied_count: 0,
    };
    await getAwayMessage();
    expect(captured[0].url).toBe("/api/settings/away-message");
  });

  it("fetches the quiet-hours window", async () => {
    nextJson = {
      enabled: false,
      start: "22:00",
      end: "07:00",
      active: false,
      minutes_until_end: null,
    };
    await getQuietHours();
    expect(captured[0].url).toBe("/api/settings/quiet-hours");
  });
});

describe("POST endpoints", () => {
  it("sends a channel message without reply_to when standalone", async () => {
    nextJson = { ok: true, message: {} };
    await sendChannelMessage("mesh-general", "hello");
    expect(captured[0].url).toBe("/api/channels/send");
    expect(bodyOf(0)).toEqual({ channel: "mesh-general", text: "hello" });
  });

  it("sends a channel reply with reply_to", async () => {
    nextJson = { ok: true, message: {} };
    await sendChannelMessage("mesh-general", "count me in", "m1".padEnd(64, "0"));
    expect(captured[0].url).toBe("/api/channels/send");
    expect(bodyOf(0)).toEqual({
      channel: "mesh-general",
      text: "count me in",
      reply_to: "m1".padEnd(64, "0"),
    });
  });

  it("sends a DM with reply / expiry / delay / poll options", async () => {
    nextJson = { ok: true, message: {}, response: {} };
    await sendMessage(
      { to: "alice" },
      "hello",
      { replyTo: "wire1", expiresIn: 3600, sendIn: 60, pollOptions: ["a", "b"] },
    );
    expect(captured[0].url).toBe("/api/messages");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      to: "alice",
      text: "hello",
      reply_to: "wire1",
      expires_in: 3600,
      send_in: 60,
      poll_options: ["a", "b"],
    });
  });

  it("sends a DM with a location pin", async () => {
    nextJson = { ok: true, message: {}, response: {} };
    await sendMessage(
      { to: "alice" },
      "",
      { location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" } },
    );
    expect(captured[0].url).toBe("/api/messages");
    expect(bodyOf(0)).toEqual({
      to: "alice",
      text: "",
      location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" },
    });
  });

  it("sends a DM with a contact card", async () => {
    nextJson = { ok: true, message: {}, response: {} };
    await sendMessage(
      { to: "alice" },
      "meet carol",
      { contact: { name: "carol", destination_hash: "cc".repeat(16) } },
    );
    expect(captured[0].url).toBe("/api/messages");
    expect(bodyOf(0)).toEqual({
      to: "alice",
      text: "meet carol",
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
  });

  it("adds a peer from a contact card", async () => {
    nextJson = {
      ok: true,
      peer: { peer: "ab".repeat(16), name: "alice", known: true, verified: false },
    };
    const result = await addPeer("ab".repeat(16));
    expect(captured[0].url).toBe("/api/peers/add");
    expect(bodyOf(0)).toEqual({ destination_hash: "ab".repeat(16) });
    expect(result.peer.name).toBe("alice");
  });

  it("sends a group message with the group key, not `to`", async () => {
    nextJson = { ok: true, message: {}, response: {} };
    await sendMessage({ group: "g123" }, "hi");
    expect(bodyOf(0)).toEqual({ group: "g123", text: "hi" });
  });

  it("edits a scheduled outbox message with text and/or send_in", async () => {
    nextJson = { ok: true, edited: [], legs: 1 };
    await editOutbox("aa".repeat(16), { text: "reworded", send_in: 3600 });
    expect(captured[0].url).toBe("/api/outbox/edit");
    expect(bodyOf(0)).toEqual({
      target: "aa".repeat(16),
      text: "reworded",
      send_in: 3600,
    });

    nextJson = { ok: true, edited: [], legs: 1 };
    await editOutbox("bb".repeat(16), { send_in: 300 });
    expect(bodyOf(1)).toEqual({ target: "bb".repeat(16), send_in: 300 });
  });

  it("snoozes and cancels a message reminder", async () => {
    nextJson = {
      ok: true,
      reminder: {
        id: "aa".repeat(8),
        message_id: "wire-1",
        kind: "peer",
        target: "ab".repeat(16),
        target_name: "alice",
        text: "hello",
        sender: "alice",
        due_at: 1700003600,
        created_at: 1700000000,
      },
    };
    const reminder = await addReminder(7, 3600);
    expect(captured[0].url).toBe("/api/reminders");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ id: 7, in_seconds: 3600 });
    expect(reminder.due_at).toBe(1700003600);

    nextJson = { ok: true, cancelled: { id: "aa".repeat(8) } };
    const cancelled = await cancelReminder("aa".repeat(8));
    expect(captured[1].url).toBe("/api/reminders/cancel");
    expect(bodyOf(1)).toEqual({ id: "aa".repeat(8) });
    expect(cancelled.id).toBe("aa".repeat(8));
  });

  it("saves and deletes a message draft", async () => {
    nextJson = {
      ok: true,
      draft: { kind: "peer", target: "ab".repeat(16), text: "hi", updated_at: 100, name: "alice" },
    };
    const draft = await saveDraft("peer", "ab".repeat(16), "hi");
    expect(captured[0].url).toBe("/api/drafts");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ kind: "peer", target: "ab".repeat(16), text: "hi" });
    expect(draft.text).toBe("hi");

    nextJson = { ok: true, deleted: true };
    const deleted = await deleteDraft("peer", "ab".repeat(16));
    expect(captured[1].url).toBe("/api/drafts/delete");
    expect(bodyOf(1)).toEqual({ kind: "peer", target: "ab".repeat(16) });
    expect(deleted).toBe(true);
  });

  it("saves and deletes a channel draft", async () => {
    nextJson = {
      ok: true,
      draft: { kind: "channel", target: "general", text: "hi all", updated_at: 100, name: "general" },
    };
    const draft = await saveDraft("channel", "general", "hi all");
    expect(captured[0].url).toBe("/api/drafts");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ kind: "channel", target: "general", text: "hi all" });
    expect(draft.kind).toBe("channel");
    expect(draft.name).toBe("general");

    nextJson = { ok: true, deleted: true };
    const deleted = await deleteDraft("channel", "general");
    expect(captured[1].url).toBe("/api/drafts/delete");
    expect(bodyOf(1)).toEqual({ kind: "channel", target: "general" });
    expect(deleted).toBe(true);
  });

  it("reacts and clears a reaction on the same route", async () => {
    nextJson = { ok: true };
    await reactToMessage("wire9", "👍");
    expect(bodyOf(0)).toEqual({ target: "wire9", reaction: "👍" });
    await clearReaction("wire9");
    expect(bodyOf(1)).toEqual({ target: "wire9", clear: true });
  });

  it("votes a Tan poll with a 0-based option index", async () => {
    nextJson = { ok: true };
    await voteTanPoll("posthash", 2);
    expect(captured[0].url).toBe("/api/tan/vote");
    expect(bodyOf(0)).toEqual({ target: "posthash", option: 2 });
  });

  it("withdraws a Tan poll vote", async () => {
    nextJson = { ok: true };
    await unvoteTanPoll("posthash");
    expect(captured[0].url).toBe("/api/tan/unvote");
    expect(bodyOf(0)).toEqual({ target: "posthash" });
  });

  it("edits a scheduled Tan post's text and time", async () => {
    nextJson = { ok: true, scheduled: { id: "abc123", text: "edited" } };
    const edited = await editScheduledTanPost("abc123", {
      text: "edited",
      sendIn: 3600,
    });
    expect(captured[0].url).toBe("/api/tan/edit-scheduled");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ id: "abc123", text: "edited", send_in: 3600 });
    expect(edited).toEqual({ id: "abc123", text: "edited" });
  });

  it("schedules a channel message with send_in seconds", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleChannelMessage("general", "later", 300);
    expect(captured[0].url).toBe("/api/channels/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ channel: "general", text: "later", send_in: 300 });
  });

  it("schedules a channel reply with its parent hash", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleChannelMessage("general", "agreed", 300, "ab".repeat(32));
    expect(captured[0].url).toBe("/api/channels/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      channel: "general",
      text: "agreed",
      send_in: 300,
      reply_to: "ab".repeat(32),
    });
  });

  it("schedules a channel poll with its options", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleChannelPoll("general", "which day?", ["Saturday", "Sunday"], 300);
    expect(captured[0].url).toBe("/api/channels/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      channel: "general",
      text: "which day?",
      poll_options: ["Saturday", "Sunday"],
      send_in: 300,
    });
  });

it("schedules a Tan repost or quote with kind and target_post", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleTanRepost("d".repeat(64), 3600);
    expect(captured[0].url).toBe("/api/tan/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      kind: "repost",
      target_post: "d".repeat(64),
      send_in: 3600,
    });
    await scheduleTanQuote("e".repeat(64), "my take", 300);
    expect(captured[1].url).toBe("/api/tan/schedule");
    expect(bodyOf(1)).toEqual({
      kind: "quote",
      target_post: "e".repeat(64),
      text: "my take",
      send_in: 300,
    });
  });


  it("schedules a Tan poll with poll_options and send_in seconds", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleTanPoll("pizza or tacos?", ["Pizza", "Tacos"], 300);
    expect(captured[0].url).toBe("/api/tan/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      text: "pizza or tacos?",
      poll_options: ["Pizza", "Tacos"],
      send_in: 300,
      expires_in: 0,
    });
  });

  it("schedules a Tan post with an image data URL", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleTanPost("later with pic", 300, {
      image: { dataUrl: "data:image/png;base64,aGVsbG8=" },
    });
    expect(captured[0].url).toBe("/api/tan/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      text: "later with pic",
      reply_to: undefined,
      send_in: 300,
      expires_in: 0,
      image: "data:image/png;base64,aGVsbG8=",
    });
  });

  it("schedules a Tan post with a contact card", async () => {
    nextJson = { ok: true, scheduled: {} };
    await scheduleTanPost("later with carol", 300, {
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
    expect(captured[0].url).toBe("/api/tan/schedule");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      text: "later with carol",
      reply_to: undefined,
      send_in: 300,
      expires_in: 0,
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
  });

  it("cancels a scheduled channel message by id", async () => {
    nextJson = { ok: true };
    await cancelScheduledChannelMessage("abc123");
    expect(captured[0].url).toBe("/api/channels/cancel-scheduled");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ id: "abc123" });
  });

  it("edits a scheduled channel message's text and time", async () => {
    nextJson = { ok: true, edited: { id: "abc123", text: "fixed" } };
    const edited = await editScheduledChannelMessage("abc123", {
      text: "fixed",
      sendIn: 3600,
    });
    expect(captured[0].url).toBe("/api/channels/edit-scheduled");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ id: "abc123", text: "fixed", send_in: 3600 });
    expect(edited.text).toBe("fixed");
  });

  it("edits only a scheduled channel message's time", async () => {
    nextJson = { ok: true, edited: { id: "abc123", text: "later" } };
    await editScheduledChannelMessage("abc123", { sendIn: 1800 });
    expect(captured[0].url).toBe("/api/channels/edit-scheduled");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ id: "abc123", send_in: 1800 });
  });

  it("votes and closes a DM poll on the DM routes", async () => {
    nextJson = { ok: true, messages: [], response: {} };
    await voteDmPoll("alice", "wire1", 2);
    expect(captured[0].url).toBe("/api/dm/vote");
    expect(bodyOf(0)).toEqual({ to: "alice", poll: "wire1", option: 2 });
    await closeDmPoll("alice", "wire1");
    expect(captured[1].url).toBe("/api/dm/close-poll");
    expect(bodyOf(1)).toEqual({ to: "alice", poll: "wire1" });
  });

  it("withdraws group and DM poll votes on the unvote routes", async () => {
    nextJson = { ok: true, messages: [], response: {} };
    await unvoteGroupPoll("crew", "wire1");
    expect(captured[0].url).toBe("/api/groups/unvote");
    expect(bodyOf(0)).toEqual({ group: "crew", poll: "wire1" });
    await unvoteDmPoll("alice", "wire1");
    expect(captured[1].url).toBe("/api/dm/unvote");
    expect(bodyOf(1)).toEqual({ to: "alice", poll: "wire1" });
  });

  it("lists, starts, stops and feeds beacons on the beacon routes", async () => {
    nextJson = { beacons: [], count: 0 };
    await getBeacons();
    expect(captured[0].url).toBe("/api/beacons");

    nextJson = { ok: true, beacon: { id: "aabbccdd" }, update: {} };
    await startBeacon(
      { peer: "alice" },
      { lat: 34.05, lon: -83.88, name: "Rock Springs Park", durationSeconds: 900, coarse: true },
    );
    expect(captured[1].url).toBe("/api/beacons/start");
    expect(bodyOf(1)).toEqual({
      peer: "alice",
      lat: 34.05,
      lon: -83.88,
      name: "Rock Springs Park",
      durationSeconds: 900,
      coarse: true,
    });

    await startBeacon({ group: "ab".repeat(16) }, { lat: 34.05, lon: -83.88 });
    expect(captured[2].url).toBe("/api/beacons/start");
    expect(bodyOf(2)).toEqual({ group: "ab".repeat(16), lat: 34.05, lon: -83.88 });

    await stopBeacon("aabbccdd");
    expect(captured[3].url).toBe("/api/beacons/stop");
    expect(bodyOf(3)).toEqual({ id: "aabbccdd" });

    await updateBeaconPosition("aabbccdd", 34.06, -83.87);
    expect(captured[4].url).toBe("/api/beacons/position");
    expect(bodyOf(4)).toEqual({ id: "aabbccdd", lat: 34.06, lon: -83.87 });

    await updateBeaconPosition("aabbccdd", 34.06, -83.87, "Elsewhere");
    expect(bodyOf(5)).toEqual({ id: "aabbccdd", lat: 34.06, lon: -83.87, name: "Elsewhere" });
  });

  it("marks read with an empty body when no conversation is given", async () => {
    nextJson = { ok: true, unread: { per_peer: {}, per_group: {}, per_channel: {}, total: 0, revision: 1 } };
    await markRead();
    expect(bodyOf(0)).toEqual({});
  });

  it("sets a disappearing default for a channel by name", async () => {
    nextJson = { ok: true };
    await setDisappearingDefault({ channel: "general" }, 300);
    expect(captured[0].url).toBe("/api/messages/disappearing");
    expect(bodyOf(0)).toEqual({ channel: "general", seconds: 300 });
    await setDisappearingDefault({ channel: "general" }, null);
    expect(bodyOf(1)).toEqual({ channel: "general", seconds: null });
  });

  it("sends a channel message with an optional expiry", async () => {
    nextJson = { ok: true, message: {} };
    await sendChannelMessage("general", "ephemeral");
    expect(captured[0].url).toBe("/api/channels/send");
    expect(bodyOf(0)).toEqual({ channel: "general", text: "ephemeral" });
    await sendChannelMessage("general", "ephemeral", undefined, 3600);
    expect(bodyOf(1)).toEqual({ channel: "general", text: "ephemeral", expires_in: 3600 });
  });

  it("marks a channel read by name", async () => {
    nextJson = { ok: true, unread: { per_peer: {}, per_group: {}, per_channel: {}, total: 0, revision: 2 } };
    const unread = await markRead({ channel: "mesh-general" });
    expect(captured[0].url).toBe("/api/messages/read");
    expect(bodyOf(0)).toEqual({ channel: "mesh-general" });
    expect(unread.total).toBe(0);
  });

  it("fetches Tan media with the author in the body", async () => {
    nextJson = { ok: true };
    await fetchTanMedia("a".repeat(64), "b".repeat(32));
    expect(captured[0].url).toBe(`/api/tan/media/${"a".repeat(64)}/fetch`);
    expect(bodyOf(0)).toEqual({ author: "b".repeat(32) });
  });

  it("sets quiet hours with only the changed fields", async () => {
    nextJson = { ok: true, quiet_hours: {} };
    await setQuietHours({ enabled: true, start: "23:00", end: "06:30" });
    expect(captured[0].url).toBe("/api/settings/quiet-hours");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ enabled: true, start: "23:00", end: "06:30" });
    await setQuietHours({ enabled: false });
    expect(bodyOf(1)).toEqual({ enabled: false });
  });

  it("fetches the own profile from /api/profile", async () => {
    nextJson = {
      author: null,
      name: "testnode",
      bio: "",
      avatar: null,
      links: [],
      version: 0,
      created_at: null,
      published: false,
    };
    const profile = await getOwnProfile();
    expect(captured[0].url).toBe("/api/profile");
    expect(captured[0].init?.method).toBeUndefined();
    expect(profile.name).toBe("testnode");
    expect(profile.published).toBe(false);
  });

  it("publishes a profile patch to /api/profile", async () => {
    nextJson = { ok: true, profile: { name: "Tester Two", version: 1 } };
    await setOwnProfile({
      name: "Tester Two",
      bio: "mesh enjoyer",
      avatar: "ab".repeat(32),
      links: ["https://example.org"],
    });
    expect(captured[0].url).toBe("/api/profile");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({
      name: "Tester Two",
      bio: "mesh enjoyer",
      avatar: "ab".repeat(32),
      links: ["https://example.org"],
    });
  });

  it("publishes a Tan post with an image data URL when attached", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("with a picture", {
      image: { dataUrl: "data:image/png;base64,iVBORw==" },
    });
    expect(captured[0].url).toBe("/api/tan/posts");
    expect(bodyOf(0)).toEqual({
      text: "with a picture",
      image: "data:image/png;base64,iVBORw==",
    });
  });

  it("publishes a Tan post's image alt text when given", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("with a picture", {
      image: { dataUrl: "data:image/png;base64,iVBORw==" },
      imageAlt: "A tabby cat asleep on a keyboard",
    });
    expect(captured[0].url).toBe("/api/tan/posts");
    expect(bodyOf(0)).toEqual({
      text: "with a picture",
      image: "data:image/png;base64,iVBORw==",
      image_alt: "A tabby cat asleep on a keyboard",
    });
  });

  it("publishes a Tan post with a contact card when attached", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("talk to carol", {
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
    expect(captured[0].url).toBe("/api/tan/posts");
    expect(bodyOf(0)).toEqual({
      text: "talk to carol",
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
  });

  it("publishes a Tan post without an image field when none is attached", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("text only");
    expect(bodyOf(0)).toEqual({ text: "text only" });
  });

  it("publishes a Tan post with a location pin", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("at the park", {
      location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" },
    });
    expect(bodyOf(0)).toEqual({
      text: "at the park",
      location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" },
    });
  });

  it("saves a Tan draft with reply and expiry", async () => {
    nextJson = { ok: true, draft: { id: 1 } };
    const draft = await saveTanDraft("half-written", {
      replyTo: "h1".padEnd(64, "0"),
      expiresIn: 3600,
    });
    expect(captured[0].url).toBe("/api/tan/drafts");
    expect(bodyOf(0)).toEqual({
      text: "half-written",
      reply_to: "h1".padEnd(64, "0"),
      expires_in: 3600,
    });
    expect(draft).toEqual({ id: 1 });
  });

  it("saves a Tan draft with its attachments", async () => {
    nextJson = { ok: true, draft: { id: 1 } };
    const draft = await saveTanDraft("with everything", {
      image: { dataUrl: "data:image/png;base64,aGVsbG8=" },
      location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" },
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
    expect(captured[0].url).toBe("/api/tan/drafts");
    expect(bodyOf(0)).toEqual({
      text: "with everything",
      image: "data:image/png;base64,aGVsbG8=",
      location: { lat: 34.05, lon: -83.88, name: "Rock Springs Park" },
      contact: { name: "carol", destination_hash: "cc".repeat(16) },
    });
    expect(draft).toEqual({ id: 1 });
  });

  it("saves a Tan draft by image descriptor when the bytes were not fetched", async () => {
    nextJson = { ok: true, draft: { id: 1 } };
    const draft = await saveTanDraft("with everything", {
      image: { sha256: "ab".repeat(32), name: "pic.png" },
    });
    expect(captured[0].url).toBe("/api/tan/drafts");
    expect(bodyOf(0)).toEqual({
      text: "with everything",
      image: { sha256: "ab".repeat(32), name: "pic.png" },
    });
    expect(draft).toEqual({ id: 1 });
  });

  it("publishes a Tan post by image descriptor", async () => {
    nextJson = { ok: true, post: {} };
    await publishTanPost("at the park", {
      image: { sha256: "ab".repeat(32), name: "pic.png" },
    });
    expect(captured[0].url).toBe("/api/tan/posts");
    expect(bodyOf(0)).toEqual({
      text: "at the park",
      image: { sha256: "ab".repeat(32), name: "pic.png" },
    });
  });

  it("saves a plain Tan draft without optional fields", async () => {
    nextJson = { ok: true, draft: { id: 2 } };
    await saveTanDraft("plain draft");
    expect(bodyOf(0)).toEqual({ text: "plain draft" });
  });

  it("discards a Tan draft by id", async () => {
    nextJson = { ok: true, draft: { id: 3 } };
    await deleteTanDraft(3);
    expect(captured[0].url).toBe("/api/tan/drafts/delete");
    expect(bodyOf(0)).toEqual({ id: 3 });
  });

  it("reads a picked file as a base64 data URL", async () => {
    const file = new File(["hello"], "pic.png", { type: "image/png" });
    await expect(readFileAsDataUrl(file)).resolves.toBe(
      "data:image/png;base64,aGVsbG8=",
    );
  });

  it("lists broadcast lists from /api/broadcasts", async () => {
    nextJson = { broadcasts: [], count: 0 };
    const lists = await getBroadcasts();
    expect(captured[0].url).toBe("/api/broadcasts");
    expect(lists).toEqual([]);
  });

  it("creates a broadcast list with name and member hashes", async () => {
    nextJson = { ok: true, broadcast: { name: "team", members: [], created_at: 1 } };
    await createBroadcast("team", ["a".repeat(32)]);
    expect(captured[0].url).toBe("/api/broadcasts");
    expect(bodyOf(0)).toEqual({ name: "team", members: ["a".repeat(32)] });
  });

  it("deletes a broadcast list by name", async () => {
    nextJson = { ok: true, name: "team" };
    await deleteBroadcast("team");
    expect(captured[0].url).toBe("/api/broadcasts/delete");
    expect(bodyOf(0)).toEqual({ broadcast: "team" });
  });

  it("renames a broadcast list by name", async () => {
    nextJson = {
      ok: true,
      broadcast: { name: "squad", members: [], created_at: 1 },
      previous_name: "team",
    };
    await renameBroadcast("team", "squad");
    expect(captured[0].url).toBe("/api/broadcasts/rename");
    expect(bodyOf(0)).toEqual({ broadcast: "team", new_name: "squad" });
  });

  it("sends a broadcast with list name and text", async () => {
    nextJson = { ok: true, name: "team", results: [], delivered: 0, queued: 0, failed: 0 };
    await sendBroadcast("team", "meet at noon");
    expect(captured[0].url).toBe("/api/broadcasts/send");
    expect(bodyOf(0)).toEqual({ broadcast: "team", text: "meet at noon" });
  });

  it("sets a channel topic with channel and topic in the body", async () => {
    nextJson = { ok: true, channel: "general", topic: {}, cleared: false };
    await setChannelTopic("general", "monthly mesh meetup");
    expect(captured[0].url).toBe("/api/channels/topic");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ channel: "general", topic: "monthly mesh meetup" });
  });

  it("pins and unpins a channel message by hash", async () => {
    nextJson = { ok: true };
    await pinChannelMessage("general", "a".repeat(64));
    expect(captured[0].url).toBe("/api/channels/pin");
    expect(bodyOf(0)).toEqual({ channel: "general", hash: "a".repeat(64) });
    await unpinChannelMessage("general", "a".repeat(64));
    expect(captured[1].url).toBe("/api/channels/unpin");
    expect(bodyOf(1)).toEqual({ channel: "general", hash: "a".repeat(64) });
  });

  it("sets the away message with only the changed fields", async () => {
    nextJson = { ok: true, away_message: {} };
    await setAwayMessage({ enabled: true, message: "back on Monday" });
    expect(captured[0].url).toBe("/api/settings/away-message");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ enabled: true, message: "back on Monday" });
    await setAwayMessage({ enabled: false });
    expect(bodyOf(1)).toEqual({ enabled: false });
  });
});

describe("forwardMessage", () => {
  it("returns the forward result on success", async () => {
    nextJson = { ok: true, message: {}, response: {} };
    const result = await forwardMessage(1, { to: "alice" });
    expect(captured[0].url).toBe("/api/messages/forward");
    expect(bodyOf(0)).toEqual({ id: 1, to: "alice" });
    expect(result).toEqual({ ok: true, message: {}, response: {} });
  });

  it("rejects when the file leg failed", async () => {
    // The bridge reports a failed file forward as HTTP 200 with
    // ok: false and file_error: the picker must show the failure
    // instead of closing on a success flag.
    nextJson = {
      ok: false,
      file_error: "no path to alice",
    };
    await expect(forwardMessage(1, { to: "alice" })).rejects.toThrow(
      "the file could not be forwarded: no path to alice",
    );
  });

  it("rejects when a group file forward missed some members", async () => {
    nextJson = {
      ok: false,
      file_messages: [],
      file_response: { ok: false, results: [] },
    };
    await expect(forwardMessage(1, { group: "crew" })).rejects.toThrow(
      "the file did not reach all members",
    );
  });
});

describe("ApiError", () => {
  it("surfaces the bridge's error message and status", async () => {
    nextOk = false;
    nextStatus = 404;
    nextJson = { error: { message: "no peer matches 'alice'" } };
    await expect(getMessages()).rejects.toMatchObject({
      message: "no peer matches 'alice'",
      status: 404,
    });
    await expect(getMessages()).rejects.toBeInstanceOf(ApiError);
  });

  it("falls back to a generic message on a non-JSON error body", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => ({ ok: false, status: 500, text: async () => "boom" }) as Response),
    );
    await expect(getMessages()).rejects.toMatchObject({ status: 500 });
  });
});

describe("URL helpers", () => {
  it("builds file / media / page / event / ws URLs", () => {
    expect(fileUrl("sender1", "my file.txt")).toBe("/api/files/sender1/my%20file.txt");
    expect(tanMediaUrl("a".repeat(64))).toBe(`/api/tan/media/${"a".repeat(64)}`);
    expect(pageFileUrl("b".repeat(32), "c".repeat(64))).toBe(
      `/api/pages/${"b".repeat(32)}/files/${"c".repeat(64)}`,
    );
    expect(eventsUrl()).toBe("/api/events");
    expect(eventsUrl(42)).toBe("/api/events?since=42");
    expect(wsUrl()).toBe("ws://example.com/ws");
  });
});

describe("linked devices", () => {
  it("fetches this device and its issued offers", async () => {
    nextJson = {
      identity: "ab".repeat(32),
      destination: "cd".repeat(32),
      paired_from: null,
      issued_offers: [],
    };
    const result = await getDevices();
    expect(captured[0].url).toBe("/api/devices");
    expect(result.issued_offers).toEqual([]);
  });

  it("mints a bundle with history by default", async () => {
    nextJson = {
      ok: true,
      token: "ab".repeat(16),
      expires_at: 1794000000,
      history_messages: 3,
      download: `/api/devices/bundle/${"ab".repeat(16)}`,
      filename: "tau-pairing-abababab-20261124-035800.json",
    };
    const result = await pairDevice();
    expect(captured[0].url).toBe("/api/devices/pair");
    expect(bodyOf(0)).toEqual({ history: true });
    expect(result.filename).toContain("tau-pairing-");
  });

  it("mints an identity-only bundle and passes a TTL through", async () => {
    nextJson = { ok: true, token: "cd".repeat(16), expires_at: 1794000000, history_messages: 0, download: "/api/devices/bundle/x", filename: "tau-pairing-x.json" };
    await pairDevice({ history: false, ttl_seconds: 600 });
    expect(bodyOf(0)).toEqual({ history: false, ttl_seconds: 600 });
  });

  it("builds the single-use bundle download URL", () => {
    expect(deviceBundleUrl("ab".repeat(16))).toBe(
      `/api/devices/bundle/${"ab".repeat(16)}`,
    );
  });

  it("revokes an offer by token", async () => {
    nextJson = {
      ok: true,
      revoked: { token: "ab".repeat(16), created_at: 1, expires_at: 2, owner: null },
    };
    await revokeDeviceOffer("ab".repeat(16));
    expect(captured[0].url).toBe("/api/devices/revoke");
    expect(bodyOf(0)).toEqual({ token: "ab".repeat(16) });
  });
});

describe("group invite links", () => {
  it("creates a group and unwraps the created group", async () => {
    const group = {
      id: "abc123",
      name: "crew",
      members: [],
      created_at: 1,
      topic: "",
      created_by_me: true,
      can_leave: true,
      ignored: false,
    };
    nextJson = { ok: true, group };
    const result = await createGroup("crew", ["a".repeat(32)]);
    expect(captured[0].url).toBe("/api/groups");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ name: "crew", members: ["a".repeat(32)] });
    // The bridge wraps the group in {ok, group}: the client must hand
    // back the group itself, or a caller reading `.id` gets undefined.
    expect(result).toEqual(group);
  });

  it("sends secret: true when creating a secret group, and omits it otherwise", async () => {
    const group = {
      id: "abc123",
      name: "crew",
      members: [],
      created_at: 1,
      topic: "",
      created_by_me: true,
      can_leave: true,
      ignored: false,
    };
    nextJson = { ok: true, group };
    await createGroup("crew", ["a".repeat(32)], { secret: true });
    expect(bodyOf(0)).toEqual({
      name: "crew",
      members: ["a".repeat(32)],
      secret: true,
    });
    nextJson = { ok: true, group };
    await createGroup("crew", ["a".repeat(32)]);
    expect(bodyOf(1)).toEqual({ name: "crew", members: ["a".repeat(32)] });
  });

  it("fetches the invite status by group", async () => {
    nextJson = { group: {}, mode: "open", generation: 0, link: null };
    await getGroupInviteStatus("abc123");
    expect(captured[0].url).toBe("/api/groups/invite?group=abc123");
    expect(captured[0].init?.method).toBeUndefined();
  });

  it("mints a link without a mode, or with one", async () => {
    nextJson = { ok: true, link: "tau://invite/abc", mode: "open", generation: 0 };
    await mintGroupInvite("abc123");
    expect(captured[0].url).toBe("/api/groups/invite");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ group: "abc123" });

    await mintGroupInvite("abc123", "closed");
    expect(bodyOf(1)).toEqual({ group: "abc123", mode: "closed" });
  });

  it("revokes invites for a group", async () => {
    nextJson = { ok: true, generation: 1 };
    await revokeGroupInvites("abc123");
    expect(captured[0].url).toBe("/api/groups/invite/revoke");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ group: "abc123" });
  });

  it("joins a group from a pasted link", async () => {
    nextJson = { ok: true, status: "pending", group: { id: "abc123" } };
    await joinGroupViaLink("tau://invite/abc");
    expect(captured[0].url).toBe("/api/groups/join");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ link: "tau://invite/abc" });
  });

  it("switches a group to announcements-only, or back", async () => {
    nextJson = {
      ok: true,
      group: { id: "abc123", announcements_only: true },
    };
    const result = await setGroupAnnouncements("abc123", true);
    expect(captured[0].url).toBe("/api/groups/announcements");
    expect(captured[0].init?.method).toBe("POST");
    expect(bodyOf(0)).toEqual({ group: "abc123", announcements_only: true });
    expect(result.group.announcements_only).toBe(true);

    await setGroupAnnouncements("abc123", false);
    expect(bodyOf(1)).toEqual({ group: "abc123", announcements_only: false });
  });
});
