import uuid, asyncio, json, os, logging
from fastapi import FastAPI, Request, WebSocket
from fastapi.middleware.cors import CORSMiddleware
import httpx
import aiosqlite
from fastapi.responses import HTMLResponse

# ================= CONFIG =================
# Если запускаем на Render, он задаёт RENDER_EXTERNAL_HOSTNAME
BASE_URL = os.getenv("RENDER_EXTERNAL_HOSTNAME")
if BASE_URL:
    BASE_URL = "https://" + BASE_URL
else:
    BASE_URL = "http://localhost:8000"

DB_FILE = "data.db"
RATE_LIMIT = 1  # sec per bot

logging.basicConfig(level=logging.INFO)

# ================= APP =================
app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
clients = []
last_request = {}

# ================= DB INIT =================
async def init_db():
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute("""
        CREATE TABLE IF NOT EXISTS bots (
            id INTEGER PRIMARY KEY,
            token TEXT UNIQUE,
            webhook_id TEXT,
            target_chat_id TEXT
        )""")
        await db.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY,
            bot_id INTEGER,
            text TEXT,
            username TEXT,
            date TEXT
        )""")
        await db.commit()

@app.on_event("startup")
async def startup():
    await init_db()
    logging.info(f"BASE_URL is set to: {BASE_URL}")

# ================= HELPERS =================
async def retry_request(url, payload):
    for _ in range(3):
        try:
            async with httpx.AsyncClient() as client:
                await client.post(url, json=payload, timeout=5)
            return
        except:
            await asyncio.sleep(1)

async def broadcast(data):
    for ws in clients:
        await ws.send_text(json.dumps(data))

# ================= BOT MANAGEMENT =================
@app.post("/bots")
async def add_bot(data: dict):
    token = data["token"]
    chat_id = data["chat_id"]
    webhook_id = str(uuid.uuid4())
    async with aiosqlite.connect(DB_FILE) as db:
        await db.execute(
            "INSERT INTO bots (token, webhook_id, target_chat_id) VALUES (?, ?, ?)",
            (token, webhook_id, chat_id)
        )
        await db.commit()
    webhook_url = f"{BASE_URL}/webhook/{webhook_id}"
    await retry_request(f"https://api.telegram.org/bot{token}/setWebhook", {"url": webhook_url})
    return {"webhook": webhook_url}

@app.get("/bots")
async def list_bots():
    async with aiosqlite.connect(DB_FILE) as db:
        cursor = await db.execute("SELECT id, token FROM bots")
        rows = await cursor.fetchall()
    return [{"id": r[0], "token": r[1][:10]+"..."} for r in rows]

# ================= WEBHOOK =================
@app.post("/webhook/{webhook_id}")
async def webhook(webhook_id: str, request: Request):
    data = await request.json()
    async with aiosqlite.connect(DB_FILE) as db:
        cursor = await db.execute("SELECT id, token, target_chat_id FROM bots WHERE webhook_id=?",(webhook_id,))
        bot = await cursor.fetchone()
    if not bot:
        return {"ok": False}
    bot_id, token, target_chat = bot
    now = asyncio.get_event_loop().time()
    if bot_id in last_request and now - last_request[bot_id] < RATE_LIMIT:
        return {"ok": True}
    last_request[bot_id] = now
    msg = data.get("message", {})
    text = msg.get("text")
    username = msg.get("from", {}).get("username","unknown")
    if text:
        async with aiosqlite.connect(DB_FILE) as db:
            await db.execute(
                "INSERT INTO messages (bot_id, text, username, date) VALUES (?, ?, ?, datetime('now'))",
                (bot_id, text, username)
            )
            await db.commit()
        await retry_request(f"https://api.telegram.org/bot{token}/sendMessage", {"chat_id": target_chat, "text": text})
        await broadcast({"bot_id": bot_id,"user": username,"text": text})
    return {"ok": True}

# ================= WEBSOCKET =================
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    clients.append(ws)
    try:
        while True:
            await ws.receive_text()
    except:
        clients.remove(ws)

# ================= FRONTEND =================
@app.get("/", response_class=HTMLResponse)
async def index():
    return f"""
<!DOCTYPE html>
<html>
<head>
<title>Telegram Bot Panel</title>
<style>
body {{ font-family: Arial; padding: 20px; }}
input {{ margin: 5px; padding: 5px; }}
button {{ padding: 5px 10px; }}
table {{ margin-top: 10px; border-collapse: collapse; }}
th, td {{ padding: 5px 10px; border: 1px solid black; }}
</style>
</head>
<body>
<h2>Bot Panel</h2>
<input id="token" placeholder="Bot Token">
<input id="chat" placeholder="Target Chat ID">
<button onclick="addBot()">Add Bot</button>
<h3>Connected Bots</h3>
<ul id="bots"></ul>
<h3>Messages</h3>
<table border="1" id="table"><tr><th>Bot</th><th>User</th><th>Text</th></tr></table>
<script>
const API_URL = "{BASE_URL}";

function addBot(){{
    fetch(API_URL+"/bots", {{
        method:"POST",
        headers:{{"Content-Type":"application/json"}},
        body:JSON.stringify({{
            token: document.getElementById("token").value,
            chat_id: document.getElementById("chat").value
        }})
    }}).then(r=>r.json()).then(d=>{{
        alert("Webhook: "+d.webhook);
        loadBots();
    }});
}}

function loadBots(){{
    fetch(API_URL+"/bots").then(r=>r.json()).then(data=>{
        let ul=document.getElementById("bots");
        ul.innerHTML="";
        data.forEach(b=>{
            let li=document.createElement("li");
            li.innerText=b.token;
            ul.appendChild(li);
        });
    }});
}}

const ws = new WebSocket(API_URL.replace("http","ws")+"/ws");
ws.onmessage=e=>{
    let d=JSON.parse(e.data);
    let r=document.getElementById("table").insertRow(1);
    r.insertCell(0).innerText=d.bot_id;
    r.insertCell(1).innerText=d.user;
    r.insertCell(2).innerText=d.text;
};

loadBots();
</script>
</body>
</html>
"""

# ================= START =================
if __name__=="__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)