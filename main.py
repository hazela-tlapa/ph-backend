from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import time
import asyncio
from typing import List, Optional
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
    if ph is None: return [0, 255, 0]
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
        if websocket in self.active_connections:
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
    state.ph = round(data.ph, 2) if data.ph is not None else 7.0
    state.adc = data.adc if data.adc is not None else 0
    state.voltaje = data.voltaje if data.voltaje is not None else 0.0
    state.ruido = data.ruido if data.ruido is not None else False
    state.bomba_on = data.bomba_on if data.bomba_on is not None else False
    state.dosificando = data.dosificando if data.dosificando is not None else False
    state.estado = data.estado if data.estado is not None else "IDLE"
    state.ts = int(time.time() * 1000)
    state.color_rgb = calcular_color_ph(state.ph)
    
    history.append({"ph": state.ph, "ts": state.ts, "umbral": state.umbral})
    await manager.broadcast(state.__dict__)
    
    respuesta = comandos_pendientes.copy()
    comandos_pendientes["activar"] = 0
    comandos_pendientes["umbral"] = None
    return respuesta

@app.post("/api/command")
async def enviar_comando(comando: dict):
    global comandos_pendientes, state
    tipo = comando.get("tipo")
    valor = comando.get("valor")
    
    print(f"Comando recibido: {tipo} - Valor: {valor}")

    if tipo == "activar":
        state.estado = "MANUAL"
        comandos_pendientes["activar"] = 1
    elif tipo == "parar":
        state.estado = "MANUAL"
        comandos_pendientes["activar"] = 0
    elif tipo == "umbral":
        try:
            valor_float = float(valor)
            if 4.5 <= valor_float <= 7.0:
                state.umbral = valor_float
                comandos_pendientes["umbral"] = valor_float
        except (ValueError, TypeError):
            pass
            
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