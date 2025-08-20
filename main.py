import asyncio, random, uuid, statistics
from datetime import datetime, timezone
from typing import Dict, List, Optional

import socketio
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware

# ---------------- Socket.IO Setup ----------------
sio = socketio.AsyncServer(async_mode="asgi", cors_allowed_origins="*")
fastapi_app = FastAPI(title="Live HR/SpO₂ Monitor (Simulated)")

# ---------------- CORS Setup ----------------
fastapi_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # In production, specify your frontend domain
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ---------------- Serve static files ----------------
@fastapi_app.get("/")
async def serve_index():
    return FileResponse("index.html")

app = socketio.ASGIApp(sio, fastapi_app)  # mount Socket.IO on FastAPI

# ---------------- Storage (in-memory) ----------------
class Session:
    def __init__(self, duration_s=10.0, interval_s=0.5):
        self.id = uuid.uuid4().hex
        self.started_at = datetime.now(tz=timezone.utc).timestamp()
        self.duration_s = duration_s
        self.interval_s = interval_s
        self.samples: List[dict] = []  # {t, hr, spo2}
        self.result: Optional[dict] = None
        self.task: Optional[asyncio.Task] = None
        self.active = True

SESSIONS: Dict[str, Session] = {}
LOGS: List[dict] = [] 

# ---------------- Simulation helpers ----------------
def simulate_step(prev_hr: Optional[float], prev_spo2: Optional[float]):
    hr = (72.0 if prev_hr is None else prev_hr) + random.uniform(-2.2, 2.6)
    spo2 = (97.5 if prev_spo2 is None else prev_spo2) + random.uniform(-0.6, 0.6)
    if random.random() < 0.05: hr += random.uniform(-8, 8)
    if random.random() < 0.03: spo2 += random.uniform(-1.5, 1.5)
    hr = max(40.0, min(200.0, hr))
    spo2 = max(80.0, min(100.0, spo2))
    return hr, spo2

def robust_average(samples: List[dict]):
    valid = [s for s in samples if 40 <= s["hr"] <= 200 and 80 <= s["spo2"] <= 100]
    if not valid:
        raise ValueError("No valid samples")
    hrs = sorted(s["hr"] for s in valid)
    os  = sorted(s["spo2"] for s in valid)
    def clip(vals):
        n = len(vals)
        lo = vals[max(0, int(0.05*(n-1)))]
        hi = vals[min(n-1, int(0.95*(n-1)))]
        return [v for v in vals if lo <= v <= hi]
    hrs_c = clip(hrs); os_c = clip(os)
    avg_hr = sum(hrs_c)/len(hrs_c)
    avg_sp = sum(os_c)/len(os_c)
    return round(avg_hr,2), round(avg_sp,2), len(valid)

def is_stable(samples: List[dict], window=8, min_samples=10, hr_std_max=2.0, sp_std_max=0.5):
    if len(samples) < max(window, min_samples): return False
    tail = samples[-window:]
    hr_std = statistics.pstdev([s["hr"] for s in tail])
    sp_std = statistics.pstdev([s["spo2"] for s in tail])
    return (hr_std <= hr_std_max) and (sp_std <= sp_std_max)

# ---------------- Session runner ----------------
async def run_session(sess: Session):
    prev_hr = prev_sp = None
    deadline = sess.started_at + sess.duration_s
    try:
        while sess.active and (datetime.now(tz=timezone.utc).timestamp() < deadline):
            hr, sp = simulate_step(prev_hr, prev_sp)
            prev_hr, prev_sp = hr, sp
            sample = {"t": datetime.now(tz=timezone.utc).timestamp(), "hr": hr, "spo2": sp}
            sess.samples.append(sample)

            # 🔹 broadcast to all clients in this session's "room"
            await sio.emit("sample", {"session_id": sess.id, "data": sample}, room=sess.id)

            if is_stable(sess.samples):
                break
            await asyncio.sleep(sess.interval_s)

        # finalize result
        avg_hr, avg_sp, used = robust_average(sess.samples)
        final = {
            "session_id": sess.id,
            "started_at": sess.started_at,
            "duration_s": round(datetime.now(tz=timezone.utc).timestamp() - sess.started_at, 2),
            "avg_hr": avg_hr,
            "avg_spo2": avg_sp,
            "samples": used
        }
        sess.result = final
        LOGS.append(final)

        await sio.emit("final", {"session_id": sess.id, "result": final}, room=sess.id)

    except Exception as e:
        await sio.emit("error", {"session_id": sess.id, "message": str(e)}, room=sess.id)
    finally:
        sess.active = False
        await sio.emit("done", {"session_id": sess.id}, room=sess.id)

# ---------------- FastAPI REST routes ----------------
@fastapi_app.post("/measure/start")
async def start_measurement():
    sess = Session(duration_s=10.0, interval_s=0.5)
    SESSIONS[sess.id] = sess
    sess.task = asyncio.create_task(run_session(sess))
    return {"session_id": sess.id}

@fastapi_app.get("/measure/result/{session_id}")
async def get_result(session_id: str):
    sess = SESSIONS.get(session_id)
    if not sess: raise HTTPException(404, "Session not found")
    if not sess.result: return JSONResponse({"status":"pending"}, status_code=202)
    return sess.result

@fastapi_app.get("/measure/logs")
async def logs(limit: int = 20):
    return list(reversed(LOGS[-limit:]))

# ---------------- Socket.IO events ----------------
@sio.event
async def connect(sid, environ):
    print("🔌 Client connected:", sid)

@sio.event
async def disconnect(sid):
    print("❌ Client disconnected:", sid)

@sio.on("join")
async def join_session(sid, data):
    """Client joins a session room to receive its events."""
    session_id = data.get("session_id")
    if session_id not in SESSIONS:
        await sio.emit("error", {"message": "Session not found"}, to=sid)
        return
    await sio.enter_room(sid, session_id)
    await sio.emit("joined", {"message": f"Joined session {session_id}"}, to=sid)