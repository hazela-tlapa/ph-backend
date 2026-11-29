from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import time
import asyncio
from typing import List
from collections import deque

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

class SystemState:
    def __init__(self):
        self.ph = 7.0
        self.adc = 511
        self.voltaje = 1.648
        self.ruido = False
        self.bomba_on = False
        self.dosificando = False
        self.estado = "IDLE"
        self.umbral = 6.0
        self.color_rgb = [0, 255, 0]
        self.ts = int(time.time() * 1000)
        self.ultimo_cambio_ph = time.time()
        self.tiempo_estabilizacion = 5.0
        self.ultimo_pulso = 0

state = SystemState()
history = deque(maxlen=120)
comandos_pendientes = {"activar": 0, "umbral": None}

class TelemetryData(BaseModel):
    ph: float
    adc: int
    voltaje: float
    ruido: bool
    bomba_on: bool
    dosificando: bool
    estado: str
    umbral: float

def calcular_color_ph(ph):
    if ph <= 3: return [255, 0, 0]
    elif ph <= 5: return [255, 165, 0]
    elif ph <= 6: return [255, 255, 0]
    elif ph <= 7: return [0, 255, 0]
    elif ph <= 9: return [0, 255, 255]
    elif ph <= 11: return [0, 0, 255]
    else: return [128, 0, 128]

def logica_control():
    global state, comandos_pendientes
    if state.estado == "MANUAL":
        return
    ahora = time.time()
    if state.ph > state.umbral:
        if ahora - state.ultimo_cambio_ph < state.tiempo_estabilizacion:
            state.estado = "ESTABILIZANDO"
            comandos_pendientes["activar"] = 0
            return
        if not state.bomba_on:
            state.estado = "PULSO"
            state.bomba_on = True
            state.dosificando = True
            comandos_pendientes["activar"] = 1
            state.ultimo_pulso = ahora
            print(f"💧 Dosificando. pH: {state.ph:.2f}")
        elif state.bomba_on and (ahora - state.ultimo_pulso) > 1.5:
            state.bomba_on = False
            state.dosificando = False
            state.estado = "ESTABILIZANDO"
            comandos_pendientes["activar"] = 0
            state.ultimo_cambio_ph = ahora
            print(f"⏸️ Estabilizando. pH: {state.ph:.2f}")
    else:
        if state.bomba_on:
            state.bomba_on = False
            state.dosificando = False
            comandos_pendientes["activar"] = 0
        state.estado = "IDLE"

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(control_loop())

async def control_loop():
    while True:
        logica_control()
        await asyncio.sleep(0.5)

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except:
                pass

manager = ConnectionManager()

@app.post("/api/telemetry")
async def recibir_telemetria(data: TelemetryData):
    global state
    state.ph = round(data.ph, 2)
    state.adc = data.adc
    state.voltaje = data.voltaje
    state.ruido = data.ruido
    state.bomba_on = data.bomba_on
    state.dosificando = data.dosificando
    state.estado = data.estado
    state.ts = int(time.time() * 1000)
    state.color_rgb = calcular_color_ph(state.ph)
    history.append({"ph": state.ph, "ts": state.ts, "umbral": state.umbral})
    await manager.broadcast(state.dict())
    respuesta = comandos_pendientes.copy()
    comandos_pendientes["activar"] = 0
    comandos_pendientes["umbral"] = None
    return respuesta

@app.post("/api/command")
async def enviar_comando(comando: dict):
    global comandos_pendientes, state
    tipo = comando.get("tipo")
    valor = comando.get("valor")
    if tipo == "activar":
        state.estado = "MANUAL"
        comandos_pendientes["activar"] = 1
    elif tipo == "parar":
        state.estado = "MANUAL"
        comandos_pendientes["activar"] = 0
    elif tipo == "umbral":
        if 4.5 <= valor <= 7.0:
            state.umbral = valor
            comandos_pendientes["umbral"] = valor
    return {"status": "ok"}

@app.get("/api/history")
async def get_history():
    return list(history)

@app.get("/api/state")
async def get_state():
    return state.__dict__

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)