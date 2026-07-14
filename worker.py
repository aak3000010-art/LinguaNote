import os
import time
import json
import redis
import yt_dlp
from google import genai
from google.genai import types
from pydantic import BaseModel
from dotenv import load_dotenv

# 1. Connect
load_dotenv()
redis_client = redis.from_url(
    os.getenv("UPSTASH_REDIS_URL"), 
    decode_responses=True, 
    socket_timeout=30,
    socket_connect_timeout=30,
    retry_on_timeout=True,
    health_check_interval=10
)
QUEUE_NAME = "linguanote_jobs"
ai_client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))
os.makedirs("downloads", exist_ok=True)

# 2. THE ELITE FIX: The Adaptive Intelligence Schema
# We force the AI to categorize the video first, then adapt its breakdown.
class DynamicAnalysis(BaseModel):
    video_category: str  # e.g., "Tech Tutorial", "Music Video", "Lecture", "Vlog"
    overview: str
    adaptive_breakdown: str  # The AI will put custom markdown here (Ingredients, Code logic, or Study notes)
    target_audience: str

def process_job(job_data):
    job_id = job_data.get("job_id")
    youtube_url = job_data.get("url")
    # Change extension to mp4 because we are downloading video now
    file_path = f"downloads/{job_id}.mp4" 
    
    print(f"\n[WORKER] Starting Job #{job_id} for URL: {youtube_url}")
    redis_client.hset(f"job_status:{job_id}", "status", "downloading")
    
    # THE MULTIMODAL FIX: Grab the absolute smallest video file available (usually 144p)
    ydl_opts = {
        'format': 'worst[ext=mp4]/worst', 
        'outtmpl': file_path, 
        'quiet': False,       
        'no_warnings': True,
        'noplaylist': True,
        'extractor_args': {'youtube': {'client': ['tv', 'mweb']}},
        'retries': 10,             
        'fragment_retries': 10,    
        'socket_timeout': 60       
    }

    try:
        print("[WORKER] Extracting low-res video + audio...")
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            ydl.download([youtube_url])
        
        print("[WORKER] Uploading MULTIMODAL file to Google Gemini API...")
        redis_client.hset(f"job_status:{job_id}", "status", "uploading to cloud")
        
        media_file = ai_client.files.upload(file=file_path)
        
        # THE FIX: Wait for Google to finish digesting the video
        print("[WORKER] Waiting for Google's servers to process the video...")
        redis_client.hset(f"job_status:{job_id}", "status", "processing on google servers")
        
        while True:
            file_info = ai_client.files.get(name=media_file.name)
            # Safely check the state 
            state = file_info.state.name if hasattr(file_info.state, 'name') else str(file_info.state)
            
            if "ACTIVE" in state:
                print("\n[WORKER] Video is ready. Proceeding...")
                break
            elif "FAILED" in state:
                raise Exception("Google failed to process the video file on their servers.")
            
            print(".", end="", flush=True)
            time.sleep(3)
        
        redis_client.hset(f"job_status:{job_id}", "status", "analyzing context")
        
        # The prompt tells the AI how to use the adaptive_breakdown field
        prompt = """
        Watch the video and listen to the audio. 
        First, determine the 'video_category'. 
        Then, write an 'overview'.
        Finally, write an 'adaptive_breakdown' in Markdown. YOU MUST ADAPT THIS TO THE CATEGORY:
        - If it's a Recipe, list ingredients and steps.
        - If it's a Coding Tutorial, list the logic and code concepts.
        - If it's a Lecture, provide syllabus points and definitions.
        - If it's Music/Entertainment, explain the visual themes and lyrics.
        """
        
        print("[WORKER] Executing dynamic context understanding...")
        response = ai_client.models.generate_content(
            model="gemini-flash-lite-latest",
            contents=[prompt, media_file],
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
                response_schema=DynamicAnalysis,
                temperature=0.2, 
            ),
        )
        
        transcript_text = response.text
        redis_client.hset(f"job_status:{job_id}", "transcript", transcript_text)
        
        print("\n--- 📝 AI DYNAMIC PREVIEW ---")
        try:
            print(transcript_text[:300] + "...\n--------------------------------\n")
        except ValueError:
            print("Response returned empty.\n")
        
        print("[WORKER] Cleaning local and cloud servers...")
        if os.path.exists(file_path):
            os.remove(file_path)
        ai_client.files.delete(name=media_file.name)
        
        redis_client.hset(f"job_status:{job_id}", "status", "completed")
        
    except Exception as e:
        print(f"[ERROR] Pipeline failed: {e}")
        redis_client.hset(f"job_status:{job_id}", "status", "failed")
        if os.path.exists(file_path):
            os.remove(file_path)

    print(f"[WORKER] Finished Job #{job_id}\n")

def start_worker():
    print("[WORKER] Booting up. Listening for jobs on the Redis rail... (Silently)")
    while True:
        try:
            result = redis_client.blpop(QUEUE_NAME, timeout=5)
            if result:
                queue, raw_data = result
                job_data = json.loads(raw_data)
                process_job(job_data)
        except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError, TimeoutError):
            pass
        except Exception as e:
            print(f"[SYSTEM] Unknown error: {e}")
            time.sleep(2) 

if __name__ == "__main__":
    start_worker()