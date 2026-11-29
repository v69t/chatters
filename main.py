"""
Discord Synthetic Activity Bot
Two selfbots simulate organic conversation from conversation.txt
Real users get groq-powered contextual replies.
Auto-recovers from token invalidation via mecx.shop temp mail.
"""

import os
import re
import json
import time
import random
import asyncio
import logging
import base64
import requests
import aiohttp
from dotenv import load_dotenv
from groq import Groq

load_dotenv()

# ─────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("SynthBot")

# ─────────────────────────────────────────────
# ENV
# ─────────────────────────────────────────────
TOKEN1       = os.getenv("TOKEN1", "")
TOKEN2       = os.getenv("TOKEN2", "")
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
CHANNEL_ID   = int(os.getenv("CHANNEL_ID", "0"))   # target channel snowflake

PASSWORDS = [
    "DT##9fAgj.7Ww.1",
    "DT##9fAgj.7Ww.2",
    "DT##9fAgj.7Ww.3",
]

CONVERSATION_FILE = "conversation.txt"
DISCORD_API       = "https://discord.com/api/v9"
MECX_API          = "https://mecx.shop/api/emails?address={email}"

# ─────────────────────────────────────────────
# SHARED STATE
# ─────────────────────────────────────────────
class SharedState:
    def __init__(self):
        self.paused          = False          # True when either token is invalid
        self.conv_index      = 0              # current position in merged conversation
        self.live_chat       = []             # rolling window of live messages sent
        self.last_msg_ids    = {}             # {username: last_message_id_sent}
        self.lock            = asyncio.Lock()
        self.resume_event    = asyncio.Event()
        self.resume_event.set()              # starts unpaused

STATE = SharedState()

# ─────────────────────────────────────────────
# CONVERSATION PARSER
# ─────────────────────────────────────────────
def parse_conversation(path: str):
    """
    Parse conversation.txt into ordered list of (username, message) tuples.
    Format: "username: message text"
    """
    if not os.path.exists(path):
        log.error(f"conversation.txt not found at {path}")
        raise FileNotFoundError(path)

    lines = []
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            raw = raw.strip()
            if not raw:
                continue
            if ": " not in raw:
                continue
            user, _, msg = raw.partition(": ")
            user = user.strip()
            msg  = msg.strip()
            if user and msg:
                lines.append((user, msg))

    log.info(f"Parsed {len(lines)} messages from {path}")
    return lines

def build_reply_set(total: int) -> set:
    """
    Randomly select 50–70% of indices to be reply messages.
    Returns a set of indices that should be sent as replies.
    """
    reply_count = random.randint(int(total * 0.50), int(total * 0.70))
    return set(random.sample(range(total), min(reply_count, total)))

# ─────────────────────────────────────────────
# TOKEN UTILITIES
# ─────────────────────────────────────────────
def decode_user_id(token: str) -> str | None:
    """Extract user ID from discord token (first base64 segment)."""
    try:
        segment = token.split(".")[0]
        # pad
        segment += "=" * (-len(segment) % 4)
        return base64.b64decode(segment).decode("utf-8")
    except Exception:
        return None

def validate_token(token: str) -> dict | None:
    """
    Call /users/@me with the token.
    Returns user object (includes email) or None if invalid.
    """
    headers = {"Authorization": token, "Content-Type": "application/json"}
    try:
        r = requests.get(f"{DISCORD_API}/users/@me", headers=headers, timeout=10)
        if r.status_code == 200:
            return r.json()   # has: id, username, email, ...
        return None
    except Exception as e:
        log.warning(f"Token validation request failed: {e}")
        return None

# ─────────────────────────────────────────────
# MECX.SHOP EMAIL POLLING
# ─────────────────────────────────────────────
def poll_email(address: str, keyword: str = None, timeout: int = 300, interval: int = 5) -> str | None:
    """
    Poll mecx.shop inbox until an email matching keyword arrives.
    Returns the full plain-text email body or None on timeout.
    """
    url      = MECX_API.format(email=address)
    deadline = time.time() + timeout
    seen     = set()

    log.info(f"[MAIL] Polling {address} for email containing '{keyword}' ...")

    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=15)
            if r.status_code == 200:
                body = r.text
                # mecx returns plain text; treat the whole body as one email blob
                # use a hash to detect new content
                h = hash(body)
                if h not in seen and body.strip():
                    seen.add(h)
                    if keyword is None or keyword.lower() in body.lower():
                        log.info(f"[MAIL] Email received for {address}")
                        return body
        except Exception as e:
            log.warning(f"[MAIL] Poll error: {e}")
        time.sleep(interval)

    log.error(f"[MAIL] Timeout waiting for email at {address}")
    return None

def extract_url_from_email(body: str, pattern: str) -> str | None:
    """Extract first URL matching the given pattern from email body."""
    urls = re.findall(r'https?://[^\s\'"<>]+', body)
    for u in urls:
        if pattern in u:
            return u
    return None

# ─────────────────────────────────────────────
# DISCORD AUTH FLOWS
# ─────────────────────────────────────────────
def discord_reset_password(reset_url: str, new_password: str) -> str | None:
    """
    Visit discord's password reset URL, POST new password.
    Returns new token if successful, else None.

    Discord reset URL format: https://discord.com/reset#token=XXXX
    The hash fragment contains the reset token; we extract it and hit the API.
    """
    session = requests.Session()
    session.headers.update({
        "Content-Type": "application/json",
        "User-Agent":   "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    })

    # Extract reset token from URL fragment or query param
    reset_token = None
    if "#token=" in reset_url:
        reset_token = reset_url.split("#token=")[-1].strip()
    elif "token=" in reset_url:
        reset_token = reset_url.split("token=")[-1].strip()

    if not reset_token:
        log.error(f"[RESET] Could not parse reset token from URL: {reset_url}")
        return None

    log.info(f"[RESET] Submitting new password with reset token ...")

    payload = {
        "password": new_password,
        "token":    reset_token,
    }
    r = session.post(f"{DISCORD_API}/auth/reset", json=payload, timeout=20)

    log.info(f"[RESET] POST /auth/reset → {r.status_code}")
    if r.status_code == 200:
        data = r.json()
        token = data.get("token")
        if token:
            log.info("[RESET] ✅ Got new token directly from reset response.")
            return token
        # sometimes token not in reset response; fall through to login
    
    return None

def discord_login(email: str, password: str) -> tuple[str | None, str | None]:
    """
    Attempt login. Returns (token, captcha_key | 'new_location' | None).
    'new_location' means discord sent a verification email.
    """
    session = requests.Session()
    session.headers.update({
        "Content-Type": "application/json",
        "User-Agent":   "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    })

    payload = {
        "login":    email,
        "password": password,
        "undelete": False,
        "login_source": None,
        "gift_code_sku_id": None,
    }

    r = session.post(f"{DISCORD_API}/auth/login", json=payload, timeout=20)
    log.info(f"[LOGIN] POST /auth/login → {r.status_code}")

    data = r.json()

    if r.status_code == 200:
        token = data.get("token")
        if token:
            log.info("[LOGIN] ✅ Login successful, token extracted.")
            return token, None

    # Check for new_location flag
    if "email" in str(data) and ("location" in str(data).lower() or data.get("code") == 50035):
        log.warning("[LOGIN] New login location detected — awaiting email verification.")
        return None, "new_location"

    log.error(f"[LOGIN] Failed: {data}")
    return None, None

def discord_authorize_new_location(auth_url: str) -> bool:
    """Visit discord's IP authorization URL."""
    try:
        r = requests.get(auth_url, timeout=20,
                         headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
        log.info(f"[AUTH] Visited new-location URL → {r.status_code}")
        return r.status_code == 200
    except Exception as e:
        log.error(f"[AUTH] Failed to visit auth URL: {e}")
        return False

# ─────────────────────────────────────────────
# FULL RECOVERY FLOW
# ─────────────────────────────────────────────
def recover_account(email: str, slot_name: str) -> str | None:
    """
    Full recovery:
    1. Wait for password reset email
    2. Visit reset URL, submit new password
    3. Try direct token from reset; if none → login
    4. Handle new_location if needed
    5. Return fresh token
    """
    log.info(f"[RECOVER:{slot_name}] Starting recovery for {email}")

    # ── Step 1: get reset email from mecx.shop
    body = poll_email(email, keyword="discord.com/reset", timeout=600, interval=5)
    if not body:
        log.error(f"[RECOVER:{slot_name}] Never received reset email.")
        return None

    reset_url = extract_url_from_email(body, "discord.com/reset")
    if not reset_url:
        reset_url = extract_url_from_email(body, "discord.com/")
    if not reset_url:
        log.error(f"[RECOVER:{slot_name}] No reset URL found in email body.")
        return None

    log.info(f"[RECOVER:{slot_name}] Reset URL found: {reset_url}")

    new_password = random.choice(PASSWORDS)
    log.info(f"[RECOVER:{slot_name}] Selected new password: {new_password}")

    # ── Step 2: attempt reset
    token = discord_reset_password(reset_url, new_password)
    if token:
        log.info(f"[RECOVER:{slot_name}] ✅ Token from reset.")
        return token

    # ── Step 3: login with new password
    log.info(f"[RECOVER:{slot_name}] No token from reset, trying login ...")
    token, flag = discord_login(email, new_password)
    if token:
        return token

    if flag == "new_location":
        # ── Step 4: handle new location
        log.info(f"[RECOVER:{slot_name}] Waiting for new-location verification email ...")
        body2 = poll_email(email, keyword="discord.com", timeout=300, interval=5)
        if not body2:
            log.error(f"[RECOVER:{slot_name}] No location-auth email.")
            return None

        auth_url = extract_url_from_email(body2, "discord.com/")
        if not auth_url:
            log.error(f"[RECOVER:{slot_name}] No auth URL in location email.")
            return None

        log.info(f"[RECOVER:{slot_name}] Authorizing IP: {auth_url}")
        discord_authorize_new_location(auth_url)

        # ── Step 5: retry login after IP auth
        time.sleep(3)
        token, _ = discord_login(email, new_password)
        if token:
            log.info(f"[RECOVER:{slot_name}] ✅ Token after IP auth.")
            return token

    log.error(f"[RECOVER:{slot_name}] Recovery failed.")
    return None

# ─────────────────────────────────────────────
# GROQ AI RESPONDER
# ─────────────────────────────────────────────
class GroqResponder:
    def __init__(self, api_key: str, conversation_text: str):
        self.client           = Groq(api_key=api_key)
        self.conversation_text = conversation_text
        self.system_prompt    = self._build_system_prompt()

    def _build_system_prompt(self) -> str:
        return f"""You are a real Discord user casually chatting in a server. 
You have been part of this ongoing conversation and have full memory of everything discussed.
Below is the conversation history that has happened before you joined the live chat:

--- CONVERSATION HISTORY ---
{self.conversation_text}
--- END HISTORY ---

Rules you must follow at all times:
- Never break character. You are a real human, not an AI.
- Never say things like "as an AI", "I'm a bot", "I was programmed", etc.
- Respond ONLY to what the user just said to you, but make it contextually aware of the full conversation history above.
- Keep replies SHORT — 1 to 2 sentences max, like a real Discord user.
- Use casual language, abbreviations, lowercase, typos occasionally — act human.
- Never greet formally. If someone says "yo" say "yo" back or just dive into the topic.
- If someone references something from the history, acknowledge it naturally.
- Never repeat yourself or the user's message back to them.
- Never ask "what do you mean?" — you have full context from the history. Use it."""

    def reply(self, speaker_name: str, real_user_msg: str, live_context: list[str]) -> str:
        """
        Generate a reply as `speaker_name` to the real user's message,
        using live_context (recent live chat lines) as extra context.
        """
        context_block = "\n".join(live_context[-30:]) if live_context else ""
        user_content  = (
            f"[LIVE CHAT SO FAR]\n{context_block}\n\n"
            f"[YOU ARE]: {speaker_name}\n"
            f"[REAL USER JUST SAID]: {real_user_msg}\n"
            f"Reply as {speaker_name} in 1-2 sentences max, casual discord style:"
        )

        try:
            chat = self.client.chat.completions.create(
                model    = "llama3-70b-8192",
                messages = [
                    {"role": "system",  "content": self.system_prompt},
                    {"role": "user",    "content": user_content},
                ],
                max_tokens  = 120,
                temperature = 0.85,
            )
            return chat.choices[0].message.content.strip()
        except Exception as e:
            log.error(f"[GROQ] Error generating reply: {e}")
            return ""

# ─────────────────────────────────────────────
# DISCORD HTTP SENDER (raw, no library dependency for sending)
# ─────────────────────────────────────────────
async def send_message(
    session:    aiohttp.ClientSession,
    token:      str,
    channel_id: int,
    content:    str,
    reply_to:   int | None = None,
) -> dict | None:
    """
    Send a message to channel_id. If reply_to is set, reply to that message ID.
    Returns the message object or None on failure.
    """
    headers = {
        "Authorization": token,
        "Content-Type":  "application/json",
    }
    payload: dict = {"content": content}

    if reply_to:
        payload["message_reference"] = {
            "message_id": str(reply_to),
            "fail_if_not_exists": False,
        }

    url = f"{DISCORD_API}/channels/{channel_id}/messages"
    try:
        async with session.post(url, headers=headers, json=payload) as r:
            if r.status == 200 or r.status == 201:
                return await r.json()
            elif r.status == 401:
                log.warning(f"[SEND] 401 Unauthorized — token invalidated.")
                return {"__invalid_token__": True}
            else:
                text = await r.text()
                log.warning(f"[SEND] {r.status}: {text[:200]}")
                return None
    except Exception as e:
        log.error(f"[SEND] Exception: {e}")
        return None

# ─────────────────────────────────────────────
# GATEWAY LISTENER (for detecting real user messages)
# ─────────────────────────────────────────────
async def gateway_listener(
    token:       str,
    channel_id:  int,
    bot_usernames: set[str],
    bot_user_ids:  set[str],
    groq_resp:   GroqResponder,
    tokens:      dict[str, str],      # {username: token}
    bot_msg_ids: dict[str, int],      # {username: last_msg_id}  — mutable ref
):
    """
    Connect to Discord gateway, listen for MESSAGE_CREATE events.
    If a real user mentions or replies to one of our bots, that bot replies via groq.
    """
    GATEWAY = "wss://gateway.discord.gg/?v=9&encoding=json"

    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(GATEWAY) as ws:
            heartbeat_interval = None
            sequence           = None
            last_hb            = 0

            async def send_heartbeat():
                await ws.send_json({"op": 1, "d": sequence})
                log.debug("[GW] Heartbeat sent")

            # Identify
            identify_payload = {
                "op": 2,
                "d":  {
                    "token":      token,
                    "intents":    512 | 32768,  # GUILD_MESSAGES + MESSAGE_CONTENT
                    "properties": {
                        "$os":      "windows",
                        "$browser": "chrome",
                        "$device":  "pc",
                    },
                },
            }

            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    op   = data.get("op")
                    t    = data.get("t")
                    d    = data.get("d", {})

                    if op == 10:  # Hello
                        heartbeat_interval = d["heartbeat_interval"] / 1000
                        await ws.send_json(identify_payload)
                        last_hb = asyncio.get_event_loop().time()

                    elif op == 11:  # Heartbeat ACK
                        pass

                    if t == "READY":
                        log.info("[GW] Gateway READY")

                    if t == "MESSAGE_CREATE":
                        await handle_incoming(
                            session, d, channel_id,
                            bot_usernames, bot_user_ids,
                            groq_resp, tokens, bot_msg_ids,
                        )

                    # Heartbeat scheduling
                    if heartbeat_interval:
                        now = asyncio.get_event_loop().time()
                        if now - last_hb >= heartbeat_interval:
                            await send_heartbeat()
                            last_hb = now

                elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    log.warning("[GW] WebSocket closed/error — reconnecting in 5s ...")
                    await asyncio.sleep(5)
                    break

async def handle_incoming(
    session:       aiohttp.ClientSession,
    msg_data:      dict,
    channel_id:    int,
    bot_usernames: set[str],
    bot_user_ids:  set[str],
    groq_resp:     GroqResponder,
    tokens:        dict[str, str],
    bot_msg_ids:   dict[str, int],
):
    """
    Evaluate incoming message.
    If a real user @mentions or replies to one of our bots — that bot replies via groq.
    """
    if str(msg_data.get("channel_id")) != str(channel_id):
        return

    author    = msg_data.get("author", {})
    author_id = str(author.get("id", ""))
    username  = author.get("username", "")

    # Ignore our own bots' messages
    if author_id in bot_user_ids:
        # Track live chat for groq context
        content = msg_data.get("content", "")
        async with STATE.lock:
            STATE.live_chat.append(f"{username}: {content}")
        return

    # This is a real user message
    content     = msg_data.get("content", "")
    msg_id      = int(msg_data.get("id", 0))
    ref         = msg_data.get("message_reference", {})
    ref_msg_id  = str(ref.get("message_id", "")) if ref else ""
    mentions    = [str(m.get("id", "")) for m in msg_data.get("mentions", [])]

    # Record real user in live chat
    async with STATE.lock:
        STATE.live_chat.append(f"{username}: {content}")

    # Determine which bot was targeted
    targeted_bot = None

    # Check @mentions
    for bid in mentions:
        if bid in bot_user_ids:
            # find username for this id
            for bname, btok in tokens.items():
                info = validate_token(btok)
                if info and str(info.get("id")) == bid:
                    targeted_bot = bname
                    break
            if targeted_bot:
                break

    # Check reply reference
    if not targeted_bot and ref_msg_id:
        for bname, last_id in bot_msg_ids.items():
            if str(last_id) == ref_msg_id:
                targeted_bot = bname
                break

    if not targeted_bot:
        return  # real user talked to no one specific — ignore

    if STATE.paused:
        log.info(f"[GW] System paused, skipping groq reply to real user.")
        return

    log.info(f"[GW] Real user '{username}' targeted bot '{targeted_bot}'. Generating groq reply ...")

    async with STATE.lock:
        ctx = list(STATE.live_chat)

    reply_text = groq_resp.reply(targeted_bot, content, ctx)
    if not reply_text:
        return

    # Random human delay 2-5s
    await asyncio.sleep(random.uniform(2, 5))

    bot_token = tokens.get(targeted_bot)
    if not bot_token:
        return

    async with aiohttp.ClientSession() as s:
        result = await send_message(s, bot_token, channel_id, reply_text, reply_to=msg_id)
        if result and not result.get("__invalid_token__"):
            rid = result.get("id")
            if rid:
                async with STATE.lock:
                    bot_msg_ids[targeted_bot] = int(rid)
                    STATE.live_chat.append(f"{targeted_bot}: {reply_text}")
            log.info(f"[GROQ REPLY] {targeted_bot} → {username}: {reply_text[:80]}")
        elif result and result.get("__invalid_token__"):
            log.warning(f"[GW] Token for {targeted_bot} invalidated during groq reply.")
            STATE.paused = True
            STATE.resume_event.clear()

# ─────────────────────────────────────────────
# CONVERSATION LOOP
# ─────────────────────────────────────────────
async def conversation_loop(
    conversation:   list[tuple[str, str]],
    reply_indices:  set[int],
    tokens:         dict[str, str],
    emails:         dict[str, str],
    bot_msg_ids:    dict[str, int],
    channel_id:     int,
):
    """
    Main loop: iterate through conversation lines, send each with random delay.
    Handles pausing and token recovery.
    """
    total = len(conversation)
    async with aiohttp.ClientSession() as session:
        idx = 0
        while idx < total:
            # Wait if paused
            if STATE.paused:
                log.warning("[CONV] System paused — waiting for token recovery ...")
                await STATE.resume_event.wait()
                log.info("[CONV] Resuming from where we left off.")

            username, message = conversation[idx]
            token             = tokens.get(username)
            if not token:
                log.error(f"[CONV] No token for user '{username}' — skipping line {idx}")
                idx += 1
                continue

            # Determine reply target
            reply_to_id = None
            if idx in reply_indices:
                # Find the other bot's last message ID
                for other_name, other_id in bot_msg_ids.items():
                    if other_name != username and other_id:
                        reply_to_id = other_id
                        break

            # Send message
            result = await send_message(session, token, channel_id, message, reply_to=reply_to_id)

            if result is None:
                # Transient error — retry after 10s
                log.warning(f"[CONV] Send failed for line {idx}, retrying in 10s ...")
                await asyncio.sleep(10)
                continue

            if result.get("__invalid_token__"):
                # Token invalidated — trigger recovery
                log.warning(f"[CONV] Token for '{username}' invalidated. Starting recovery ...")
                STATE.paused = True
                STATE.resume_event.clear()

                email = emails.get(username)
                if not email:
                    log.error(f"[CONV] No email stored for '{username}' — cannot recover.")
                    return

                # Run recovery in executor to not block event loop
                loop       = asyncio.get_event_loop()
                new_token  = await loop.run_in_executor(None, recover_account, email, username)

                if new_token:
                    tokens[username] = new_token
                    log.info(f"[CONV] ✅ Recovery successful for '{username}'. Resuming ...")
                    STATE.paused = False
                    STATE.resume_event.set()
                    # Don't advance idx — retry same message with new token
                    continue
                else:
                    log.error(f"[CONV] ❌ Recovery failed for '{username}'. Halting.")
                    return

            # Successful send
            sent_id = result.get("id")
            if sent_id:
                async with STATE.lock:
                    bot_msg_ids[username] = int(sent_id)
                    STATE.live_chat.append(f"{username}: {message}")

            log.info(
                f"[CONV] [{idx+1}/{total}] "
                f"{'↩ REPLY' if reply_to_id else '📝 PLAIN'} "
                f"{username}: {message[:60]}"
            )

            idx += 1

            # Random human-like gap 4–10 seconds
            gap = random.uniform(4.0, 10.0)
            await asyncio.sleep(gap)

    log.info("[CONV] ✅ All conversation lines sent.")

# ─────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────
async def main():
    # ── Validate env
    if not TOKEN1 or not TOKEN2:
        log.error("TOKEN1 and TOKEN2 must be set in environment variables.")
        return
    if not GROQ_API_KEY:
        log.error("GROQ_API_KEY must be set in environment variables.")
        return
    if not CHANNEL_ID:
        log.error("CHANNEL_ID must be set in environment variables.")
        return

    log.info("=" * 60)
    log.info("  Discord Synthetic Activity Bot — Starting Up")
    log.info("=" * 60)

    # ── Validate tokens
    log.info("[INIT] Validating TOKEN1 ...")
    user1_info = validate_token(TOKEN1)
    if not user1_info:
        log.error("[INIT] TOKEN1 is invalid. Aborting.")
        return
    log.info(f"[INIT] TOKEN1 ✅ → {user1_info['username']}#{user1_info.get('discriminator','0')} | {user1_info.get('email','?')}")

    log.info("[INIT] Validating TOKEN2 ...")
    user2_info = validate_token(TOKEN2)
    if not user2_info:
        log.error("[INIT] TOKEN2 is invalid. Aborting.")
        return
    log.info(f"[INIT] TOKEN2 ✅ → {user2_info['username']}#{user2_info.get('discriminator','0')} | {user2_info.get('email','?')}")

    u1_name  = user1_info["username"]
    u2_name  = user2_info["username"]
    u1_email = user1_info.get("email", "")
    u2_email = user2_info.get("email", "")
    u1_id    = str(user1_info["id"])
    u2_id    = str(user2_info["id"])

    # ── Check emails are primehosts.net
    for name, email in [(u1_name, u1_email), (u2_name, u2_email)]:
        if "primehosts.net" not in email:
            log.warning(f"[INIT] {name}'s email '{email}' is not @primehosts.net — recovery may not work.")
        else:
            log.info(f"[INIT] {name} email confirmed: {email}")

    tokens      = {u1_name: TOKEN1, u2_name: TOKEN2}
    emails      = {u1_name: u1_email, u2_name: u2_email}
    bot_user_ids = {u1_id, u2_id}
    bot_msg_ids: dict[str, int] = {u1_name: 0, u2_name: 0}

    # ── Parse conversation
    conversation = parse_conversation(CONVERSATION_FILE)
    if not conversation:
        log.error("[INIT] conversation.txt is empty or malformed.")
        return

    # Remap conversation usernames to actual discord usernames
    # Determine who is "user1" and "user2" in the file (first two unique names)
    file_users   = []
    for u, _ in conversation:
        if u not in file_users:
            file_users.append(u)
        if len(file_users) == 2:
            break

    if len(file_users) < 2:
        log.error("[INIT] conversation.txt must have at least 2 distinct users.")
        return

    name_map = {file_users[0]: u1_name, file_users[1]: u2_name}
    conversation = [(name_map.get(u, u), m) for u, m in conversation]
    log.info(f"[INIT] Mapped '{file_users[0]}' → '{u1_name}', '{file_users[1]}' → '{u2_name}'")

    # ── Build reply set
    reply_indices = build_reply_set(len(conversation))
    log.info(f"[INIT] {len(reply_indices)}/{len(conversation)} messages selected as replies ({len(reply_indices)/len(conversation)*100:.0f}%)")

    # ── Init groq with conversation.txt content
    log.info("[INIT] Loading conversation into Groq context ...")
    with open(CONVERSATION_FILE, "r", encoding="utf-8") as f:
        raw_conv_text = f.read()
    groq_resp = GroqResponder(GROQ_API_KEY, raw_conv_text)
    log.info("[INIT] Groq context loaded ✅")

    log.info("=" * 60)
    log.info(f"  Channel: {CHANNEL_ID}")
    log.info(f"  Bot 1:   {u1_name} ({u1_email})")
    log.info(f"  Bot 2:   {u2_name} ({u2_email})")
    log.info(f"  Lines:   {len(conversation)}")
    log.info("=" * 60)
    log.info("[INIT] Starting conversation loop and gateway listener ...")

    # ── Run everything concurrently
    await asyncio.gather(
        conversation_loop(
            conversation, reply_indices,
            tokens, emails, bot_msg_ids, CHANNEL_ID,
        ),
        gateway_listener(
            TOKEN1, CHANNEL_ID,
            {u1_name, u2_name}, bot_user_ids,
            groq_resp, tokens, bot_msg_ids,
        ),
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("[EXIT] Stopped by user.")
