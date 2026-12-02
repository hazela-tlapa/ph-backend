"""Backend de monitoreo para el control de pH (ESP32 -> API -> dashboard).

El ESP32 envia la telemetria a POST /api/telemetry y recibe, como mucho, un
comando pendiente en la respuesta. Este servicio NO controla la bomba: el unico
controlador es el firmware del ESP32 (con sus propias validaciones de seguridad).
"""

from collections import deque
from contextlib import asynccontextmanager
from typing import List, Optional

import asyncio
import os
import time

from fastapi import FastAPI, Header, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

try:
    from dotenv import load_dotenv
    load_dotenv()  # en Render las variables del panel tienen prioridad
except ImportError:
    pass

# ---------------------------------------------------------------------------
# Configuracion
# ---------------------------------------------------------------------------

DEVICE_KEY = os.getenv("DEVICE_KEY", "").strip()

OFFLINE_AFTER_S = 20       # sin datos durante este tiempo -> dispositivo offline
COMMAND_TTL_S = 30         # un comando no confirmado expira
HISTORY_MAX = 5000         # puntos de pH en memoria
HISTORY_MIN_DELTA = 0.01   # pH minimo para guardar un punto nuevo
HISTORY_MAX_GAP_S = 30     # aunque no cambie, se guarda un punto cada 30 s
EVENTS_MAX = 100

ESTADOS_VALIDOS = {"IDLE", "MEZCLANDO", "DOSIFICANDO", "TERMINADO", "FALLA", "PULSO_BANCO"}


def now_ms() -> int:
    return int(time.time() * 1000)


def color_ph(ph: Optional[float]) -> List[int]:
    if ph is None:
        return [148, 163, 184]
    if ph <= 3:
        return [220, 38, 38]
    if ph <= 5:
        return [234, 88, 12]
    if ph <= 6:
        return [202, 138, 4]
    if ph <= 7:
        return [22, 163, 74]
    if ph <= 9:
        return [8, 145, 178]
    if ph <= 11:
        return [37, 99, 235]
    return [124, 58, 237]


# ---------------------------------------------------------------------------
# Estado en memoria
# ---------------------------------------------------------------------------

DEFAULT_STATE = {
    "ph": None,
    "adc": 0,
    "voltaje": 0.0,
    "ruido": False,
    "bomba_on": False,
    "dosificando": False,
    "estado": "SIN_DATOS",
    "estado_id": None,
    "umbral": 6.0,
    "motivo": "Esperando datos del dispositivo",
    "modulos": "-",
    "pulsos": 0,
    "ultimo_pulso_hace": None,
    "sensor_valido": False,
    "simulacion": False,
    "rssi": None,
    "uptime": None,
    "color_rgb": color_ph(None),
    "ultimo_evento": None,
}


class Store:
    def __init__(self) -> None:
        self.data = dict(DEFAULT_STATE)
        self.history: deque = deque(maxlen=HISTORY_MAX)
        self.events: deque = deque(maxlen=EVENTS_MAX)
        self.pending: Optional[dict] = None
        self.cmd_seq = 0
        self.last_seen = 0.0
        self.last_ts = 0
        self.was_online = False

    def online(self) -> bool:
        if not self.last_seen:
            return False
        return (time.time() - self.last_seen) <= OFFLINE_AFTER_S

    def view(self) -> dict:
        age = (time.time() - self.last_seen) if self.last_seen else None
        out = dict(self.data)
        out["online"] = self.online()
        out["edad_dato"] = round(age, 1) if age is not None else None
        out["ts"] = self.last_ts
        return out

    def add_event(self, text: str) -> None:
        text = (text or "").strip()
        # Evita duplicados por reintentos, pero permite que un evento se repita mas tarde.
        if not text or text in list(self.events)[-10:]:
            return
        self.events.append(text)
        self.data["ultimo_evento"] = text

    def pending_command(self) -> Optional[dict]:
        if self.pending and time.time() - self.pending["creado"] > COMMAND_TTL_S:
            self.pending = None
        return self.pending


store = Store()


# ---------------------------------------------------------------------------
# WebSockets
# ---------------------------------------------------------------------------

class ConnectionManager:
    def __init__(self) -> None:
        self.active: List[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self.active:
            self.active.remove(websocket)

    async def broadcast(self, message: dict) -> None:
        for websocket in list(self.active):
            try:
                await websocket.send_json(message)
            except Exception:
                self.disconnect(websocket)


manager = ConnectionManager()


async def offline_watch() -> None:
    """Avisa al dashboard cuando el dispositivo deja de enviar datos."""
    while True:
        await asyncio.sleep(5)
        online = store.online()
        if store.was_online and not online:
            await manager.broadcast(store.view())
        store.was_online = online


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(offline_watch())
    yield
    task.cancel()


app = FastAPI(title="Control pH Puebla", version="2.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Modelos
# ---------------------------------------------------------------------------

class TelemetryData(BaseModel):
    ph: Optional[float] = None
    adc: Optional[int] = None
    voltaje: Optional[float] = None
    ruido: bool = False
    bomba_on: bool = False
    dosificando: bool = False
    estado: str = "DESCONOCIDO"
    estado_id: Optional[int] = None
    umbral: Optional[float] = None
    motivo: Optional[str] = None
    modulos: Optional[str] = None
    pulsos: Optional[int] = None
    ultimo_pulso_hace: Optional[int] = None
    sensor_valido: Optional[bool] = None
    simulacion: Optional[bool] = None
    rssi: Optional[int] = None
    uptime: Optional[int] = None
    ack: Optional[int] = None
    eventos: List[str] = []


class Command(BaseModel):
    tipo: str
    valor: Optional[float] = None


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/")
async def root():
    return {"servicio": "Control pH Puebla", "estado": "ok", "docs": "/docs"}


@app.get("/api/health")
@app.get("/health")
async def health():
    return {
        "status": "ok",
        "online": store.online(),
        "edad_dato": store.view()["edad_dato"],
        "historial": len(store.history),
        "eventos": len(store.events),
    }


@app.post("/api/telemetry")
async def recibir_telemetria(data: TelemetryData, x_device_key: Optional[str] = Header(default=None)):
    """Recibe telemetria del ESP32 y devuelve el comando pendiente (si hay)."""
    if DEVICE_KEY and x_device_key != DEVICE_KEY:
        raise HTTPException(status_code=401, detail="Clave de dispositivo invalida")

    if data.ack and store.pending and data.ack == store.pending["id"]:
        store.pending = None

    estado = data.estado if data.estado in ESTADOS_VALIDOS else (data.estado or "DESCONOCIDO")
    ph = None if data.ph is None else round(float(data.ph), 2)

    store.data.update(
        {
            "ph": ph,
            "adc": data.adc if data.adc is not None else store.data["adc"],
            "voltaje": round(data.voltaje, 3) if data.voltaje is not None else store.data["voltaje"],
            "ruido": bool(data.ruido),
            "bomba_on": bool(data.bomba_on),
            "dosificando": bool(data.dosificando),
            "estado": estado,
            "estado_id": data.estado_id,
            "umbral": data.umbral if data.umbral is not None else store.data["umbral"],
            "motivo": data.motivo or store.data["motivo"],
            "modulos": data.modulos or store.data["modulos"],
            "pulsos": data.pulsos if data.pulsos is not None else store.data["pulsos"],
            "ultimo_pulso_hace": data.ultimo_pulso_hace,
            "sensor_valido": bool(data.sensor_valido),
            "simulacion": bool(data.simulacion),
            "rssi": data.rssi,
            "uptime": data.uptime,
            "color_rgb": color_ph(ph),
        }
    )
    store.last_seen = time.time()
    store.last_ts = now_ms()

    for evento in data.eventos:
        store.add_event(evento)

    # Historial: un punto cuando el pH cambia o cada 30 s.
    if ph is not None:
        last = store.history[-1] if store.history else None
        cambio = last is None or last.get("ph") is None or abs(last["ph"] - ph) >= HISTORY_MIN_DELTA
        viejo = last is None or (store.last_ts - last["ts"]) >= HISTORY_MAX_GAP_S * 1000
        if cambio or viejo:
            store.history.append({"ts": store.last_ts, "ph": ph, "umbral": store.data["umbral"]})

    await manager.broadcast(store.view())
    return {"ok": True, "cmd": store.pending_command()}


@app.post("/api/command")
async def enviar_comando(cmd: Command):
    """Encola un comando para el dispositivo (se entrega en su proxima telemetria)."""
    tipo = (cmd.tipo or "").strip().lower()
    # "activar" se acepta como alias por compatibilidad con dashboards antiguos.
    if tipo == "activar":
        tipo = "iniciar"
    if tipo not in {"iniciar", "parar", "umbral"}:
        raise HTTPException(status_code=422, detail="Tipo de comando no valido")

    if tipo == "umbral":
        if cmd.valor is None or not (4.5 <= cmd.valor <= 7.0):
            raise HTTPException(status_code=422, detail="El umbral debe estar entre 4.5 y 7.0")

    if not store.online():
        raise HTTPException(
            status_code=409,
            detail="El dispositivo no esta enviando datos; comando no enviado",
        )

    store.cmd_seq += 1
    store.pending = {
        "id": store.cmd_seq,
        "tipo": tipo,
        "valor": cmd.valor if tipo == "umbral" else None,
        "creado": time.time(),
    }
    return {"status": "ok", "cmd": store.pending}


@app.get("/api/state")
async def get_state():
    return store.view()


@app.get("/api/history")
async def get_history(limit: int = Query(default=180, ge=1, le=HISTORY_MAX)):
    return list(store.history)[-limit:]


@app.get("/api/events")
async def get_events(limit: int = Query(default=30, ge=1, le=EVENTS_MAX)):
    return list(store.events)[-limit:][::-1]


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        await websocket.send_json(store.view())
        while True:
            # El dashboard no envia mensajes; esto mantiene viva la conexion.
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception:
        manager.disconnect(websocket)
