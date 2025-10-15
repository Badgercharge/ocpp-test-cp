import asyncio, os, logging
import websockets
from dotenv import load_dotenv
from ocpp.v16 import call, call_result
from ocpp.v16.enums import Action, RegistrationStatus, ChargingProfileStatus
from ocpp.v16 import ChargePoint as CP

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("cp")

CP_ID = os.getenv("CP_ID", "testbox1")
CS_URL = os.getenv("CS_URL")  # z.B. wss://<dein-render>.onrender.com/ocpp/testbox1
VENDOR = os.getenv("VENDOR", "TestCo")
MODEL  = os.getenv("MODEL", "SimBox")
HEARTBEAT_SEC = int(os.getenv("HEARTBEAT_SEC", "30"))

class TestChargePoint(CP):
    async def send_boot(self):
        req = call.BootNotification(charge_point_model=MODEL, charge_point_vendor=VENDOR)
        res: call_result.BootNotification = await self.call(req)
        log.info("BootNotification -> status=%s interval=%s", getattr(res.status, "value", res.status), getattr(res, "interval", None))
        return res

    async def heartbeat_loop(self):
        while True:
            try:
                res: call_result.Heartbeat = await self.call(call.Heartbeat())
                log.info("Heartbeat ack: %s", getattr(res, "current_time", None))
            except Exception as e:
                log.exception("Heartbeat failed: %s", e)
                break
            await asyncio.sleep(HEARTBEAT_SEC)

    @CP.on(Action.set_charging_profile)
    async def on_set_charging_profile(self, connector_id, cs_charging_profiles, **kwargs):
        try:
            schedule = cs_charging_profiles.get("charging_schedule", {})
            periods = schedule.get("charging_schedule_period", [])
            limit_a = float(periods[0].get("limit")) if periods else 0.0
            log.info("SetChargingProfile: connector=%s, limit=%.2f A", connector_id, limit_a)
            return call_result.SetChargingProfile(status=ChargingProfileStatus.accepted)
        except Exception as e:
            log.exception("Error handling SetChargingProfile: %s", e)
            return call_result.SetChargingProfile(status=ChargingProfileStatus.rejected)

async def run():
    assert CS_URL, "CS_URL (WebSocket zum Backend) fehlt!"
    async with websockets.connect(CS_URL, subprotocols=["ocpp1.6"]) as ws:
        cp = TestChargePoint(CP_ID, ws)
        asyncio.create_task(cp.start())
        await cp.send_boot()
        await cp.heartbeat_loop()

if __name__ == "__main__":
    asyncio.run(run())
