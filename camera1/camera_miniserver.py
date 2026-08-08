from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import requests
import time
import asyncio
import os
import cv2
import threading
import json


SETTINGS_FILE = "D:\\projects\\autoscale_cameras\\camera1\\config.json"
CONFIG_RTSP_URL = "rtsp"
CONFIG_SNAPSHOT_URL = "snapshot"
CONFIG_USERNAME = "username"
CONFIG_PASSWORD = "password"

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class RtspUrl(BaseModel):
	rtsp: str

class SnapshotUrl(BaseModel):
	snapshot: str

class Auth(BaseModel):
	username: str
	password: str

class Config(RtspUrl, SnapshotUrl, Auth):
	pass


class CameraStream:
	def __init__(self, rtsp_url=None, snapshot_url=None, username=None, password=None):
		self.rtsp_url = rtsp_url
		self.snapshot_url = snapshot_url
		self.username = username
		self.password = password
		self.cap = None
		self.frame = None
		self.encoded_frame = None
		self.running = False
		self.thread = None
		self.client_count = 0
		self.retry_attempts = 100
		self.lock = threading.Lock()

		
	def validate_rtsp_url(self, rtsp_url):
		cap = cv2.VideoCapture(rtsp_url)
		if not cap.isOpened():
			cap.release()
			return False
		ret, _ = cap.read()
		cap.release()
		return ret
		
	def set_rtsp_url(self, rtsp_url):
		# if not self.validate_rtsp_url(rtsp_url):
		# 	raise ValueError("Invalid RTSP URL")
		self.rtsp_url = rtsp_url
		if self.running:
			self.stop()
			self.start()

	def start(self):
		if not self.running and self.rtsp_url:
			self.cap = cv2.VideoCapture(self.rtsp_url)
			if not self.cap.isOpened():
				raise ValueError("Invalid RTSP URL")
			self.running = True
			self.thread = threading.Thread(target=self.update, args=(), daemon=True)
			self.thread.start()
			wait_seconds = 5
			while self.cap.isOpened() and self.get_frame() is None and wait_seconds > 0:
				time.sleep(1)
				wait_seconds -= 1
			self.running = self.get_frame() is not None

	def update(self):
		print("thread started")
		while self.running:
			ret, frame = self.cap.read()
			if ret:
				self.frame = frame
				_, buffer = cv2.imencode('.jpg', frame)
				self.encoded_frame = buffer.tobytes()
			else:
				# Handle connection loss
				retry_attempts = self.retry_attempts
				while retry_attempts != 0:
					self.cap = cv2.VideoCapture(self.rtsp_url)
					if self.cap.isOpened():
						break
					retry_attempts -= 1
					time.sleep(2) # wait before rtrying
				if not self.cap.isOpened():
					self.running = False
					self.frame = None
					self.encoded_frame = None
					break
				
		if self.cap is not None:
			self.cap.release()
		print("thread is ended")

	def stop(self):
		self.running = False
		self.frame = None
		self.encoded_frame = None
		if self.thread is not None:
			self.thread.join()
			if self.cap is not None:
				self.cap.release()

	def get_frame(self):
		if not self.running:
			self.frame = None
			self.encoded_frame = None
		return self.encoded_frame


	def increment_client_count(self):
		with self.lock:
			self.client_count += 1
			if self.client_count == 1:  # First client
				self.start()
			elif not self.running and self.client_count > 1:
				self.client_count -= 1
				self.start()


	def decrement_client_count(self):
		with self.lock:
			if self.client_count > 0:
				self.client_count -= 1
			if self.client_count == 0:  # Last client disconnected
				self.stop()

	def get_client_count(self):
		return self.client_count

def get_config(key):
	value = None
	if os.path.isfile(SETTINGS_FILE):
		with open(SETTINGS_FILE, "r") as f:
			settings = f.read()
		try:
			settings = json.loads(settings)
			value = settings.get(key)
			if value == "":
				value = None
		except:
			pass
	return value

def get_configs():
	values = {}
	if os.path.isfile(SETTINGS_FILE):
		with open(SETTINGS_FILE, "r") as f:
			settings = f.read()
		try:
			values = json.loads(settings)
		except:
			pass
	return values

def set_config(key, value):
	settings = {}
	if os.path.isfile(SETTINGS_FILE):
		with open(SETTINGS_FILE, "r") as f:
			settings = f.read()
		try:
			settings = json.loads(settings)
		except:
			pass
	settings[key] = value
	with open(SETTINGS_FILE, "w") as f:
		f.write(json.dumps(settings))

def set_configs(data: dict):
	settings = {}
	if os.path.isfile(SETTINGS_FILE):
		with open(SETTINGS_FILE, "r") as f:
			settings = f.read()
		try:
			settings = json.loads(settings)
		except:
			pass
	for key, value in data.items():
		settings[key] = value
	with open(SETTINGS_FILE, "w") as f:
		f.write(json.dumps(settings))

settings = get_configs()
camera_stream = CameraStream(rtsp_url=settings.get(CONFIG_RTSP_URL),
							 snapshot_url=settings.get(CONFIG_SNAPSHOT_URL),
							 username=settings.get(CONFIG_USERNAME),
							 password=settings.get(CONFIG_PASSWORD))

@app.post("/rtsp")
async def set_rtsp(rtsp_url: RtspUrl):
	try:
		rtsp = rtsp_url.rtsp_url
		camera_stream.set_rtsp_url(rtsp)
		set_config(CONFIG_RTSP_URL, rtsp)
		return {"status": "RTSP URL set"}
	except Exception as e:
		raise HTTPException(status_code=400, detail=str(e))

@app.get("/rtsp")
async def get_rtsp():
    return {CONFIG_RTSP_URL: camera_stream.rtsp_url}

@app.post("/snapshoturl")
async def set_snapshot(snapshot_url: SnapshotUrl):
	try:
		set_config(CONFIG_SNAPSHOT_URL, snapshot_url.snapshot_url)
		camera_stream.snapshot_url = snapshot_url.snapshot_url
		return {"status": "Snapshot URL set"}
	except Exception as e:
		raise HTTPException(status_code=400, detail=str(e))

@app.get("/snapshoturl")
async def get_snapshot():
    return {CONFIG_SNAPSHOT_URL: camera_stream.snapshot_url}

@app.post("/auth")
async def set_auth(auth: Auth):
	try:
		settings = {
			CONFIG_USERNAME: auth.username,
			CONFIG_PASSWORD: auth.password
		}
		set_configs(settings)
		camera_stream.username = auth.username
		camera_stream.password = auth.password
		return {"status": "Auth set"}
	except Exception as e:
		raise HTTPException(status_code=400, detail=str(e))

@app.get("/auth")
async def get_auth():
    return {CONFIG_USERNAME: camera_stream.username,
			CONFIG_PASSWORD: camera_stream.password}

@app.post("/config")
async def set_configuration(config: Config):
	try:
		settings = {
			CONFIG_RTSP_URL: config.rtsp,
			CONFIG_SNAPSHOT_URL: config.snapshot,
			CONFIG_USERNAME: config.username,
			CONFIG_PASSWORD: config.password
		}
		set_configs(settings)
		camera_stream.rtsp_url = config.rtsp
		camera_stream.snapshot_url = config.snapshot
		camera_stream.username = config.username
		camera_stream.password = config.password
		
		camera_stream.set_rtsp_url(camera_stream.rtsp_url)
	
		return {"status": "Configuration set"}
	except Exception as e:
		raise HTTPException(status_code=400, detail=str(e))

@app.get("/config")
async def get_configuration():
    return {CONFIG_RTSP_URL: camera_stream.rtsp_url,
			CONFIG_SNAPSHOT_URL: camera_stream.snapshot_url,
			CONFIG_USERNAME: camera_stream.username,
			CONFIG_PASSWORD: camera_stream.password}

@app.post("/start")
async def start_camera():
	try:
		camera_stream.start()
		return {"status": "started"}
	except Exception as e:
		raise HTTPException(status_code=500, detail=str(e))

@app.post("/stop")
async def stop_camera():
	try:
		camera_stream.stop()
		return {"status": "stopped"}
	except Exception as e:
		raise HTTPException(status_code=500, detail=str(e))

@app.post("/restart")
async def restart_camera():
	try:
		camera_stream.set_rtsp_url(camera_stream.rtsp_url)
		return {"status": "restarted", "rtsp_url": camera_stream.rtsp_url}
	except Exception as e:
		raise HTTPException(status_code=400, detail=str(e))

@app.post("/increment")
async def increment_client():
    camera_stream.increment_client_count()
    return {"status": "incremented"}

@app.post("/decrement")
async def decrement_client():
    camera_stream.decrement_client_count()
    return {"status": "decremented"}

async def generate_frames():
	try:
		while camera_stream.running:
			frame = camera_stream.get_frame()
			if frame:
				yield (b'--frame\r\n'
						b'Content-Type: image/jpeg\r\n\r\n' + frame + b'\r\n')
			else:
				yield (b'--frame\r\n'
						b'Content-Type: text/plain\r\n\r\nConnection lost to the camera. Attempting to reconnect...\r\n')
			await asyncio.sleep(0.1)  # Adjust the delay as needed
		
	except GeneratorExit:
		pass
	finally:
		print("decrement")
		camera_stream.decrement_client_count()

@app.get("/video")
async def video_feed():
	if camera_stream.rtsp_url is None:
		return JSONResponse(content={"error": "RTSP URL not set"}, status_code=400)
	try:
		camera_stream.increment_client_count()
	except ValueError as e:
		raise HTTPException(status_code=400, detail=str(e))
	return StreamingResponse(generate_frames(),
								media_type="multipart/x-mixed-replace; boundary=frame")

@app.get("/frame")
async def get_frame_as_image():
	if camera_stream.rtsp_url is None:
		return JSONResponse(content={"error": "RTSP URL not set"}, status_code=400)
	frame = camera_stream.get_frame()
	if frame is None:
		return JSONResponse(content={"error": "No frame available"}, status_code=500)
	return Response(content=frame, media_type="image/jpeg")

@app.get("/snapshot")
async def get_snapshot():
	session = requests.Session()
	session.auth = (camera_stream.username, camera_stream.password)
	try:
		response = session.post(camera_stream.snapshot_url)
		if response.status_code == 200:
			return Response(content=response.content, media_type="image/jpeg")
		return Response(content=response.text, status_code=response.status_code)
	except Exception as e:
		raise HTTPException(status_code=500, detail=str(e))

@app.get("/clients")
async def get_client_count():
	count = camera_stream.get_client_count()
	return JSONResponse(content={"client_count": count})

if __name__ == "__main__":
	import uvicorn
	uvicorn.run(app, host="0.0.0.0", port=5451)