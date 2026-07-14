import os
import json
import uuid
import redis
import gradio as gr
from dotenv import load_dotenv

# 1. Connect to the Cloud
load_dotenv()
redis_client = redis.from_url(os.getenv("UPSTASH_REDIS_URL"), decode_responses=True)
QUEUE_NAME = "linguanote_jobs"

def submit_job(youtube_url):
    if not youtube_url:
        return "Error: Empty URL", "", gr.Timer(active=False)
    
    job_id = str(uuid.uuid4())[:8]
    job_ticket = {"job_id": job_id, "url": youtube_url}
    
    redis_client.hset(f"job_status:{job_id}", "status", "queued")
    redis_client.hset(f"job_status:{job_id}", "transcript", "")
    
    redis_client.rpush(QUEUE_NAME, json.dumps(job_ticket))
    
    return f"Job ID: {job_id} (Status: queued)", "Waiting for backend...", gr.Timer(active=True, value=2)

def check_status(status_text):
    if not status_text or "Job ID:" not in status_text:
        return status_text, "Please submit a job first.", gr.Timer(active=False)
    
    try:
        job_id = status_text.split("Job ID: ")[1].split(" ")[0]
    except:
        return status_text, "Invalid Job ID format.", gr.Timer(active=False)

    current_status = redis_client.hget(f"job_status:{job_id}", "status")
    transcript = redis_client.hget(f"job_status:{job_id}", "transcript")

    if current_status == "completed":
        raw_data = transcript or "{}"
        try:
            data = json.loads(raw_data)
            category = data.get('video_category', 'Unknown')
            
            # Dynamically plate the data
            formatted_ui = f"### 🏷️ Category: {category}\n"
            formatted_ui += f"**🎯 Target Audience:** {data.get('target_audience', 'General')}\n\n"
            formatted_ui += f"---\n\n### 📊 Overview\n{data.get('overview', 'No overview provided.')}\n\n"
            formatted_ui += f"---\n\n### 🧠 Detailed Breakdown\n{data.get('adaptive_breakdown', 'No breakdown provided.')}"
            
        except Exception:
            formatted_ui = raw_data 
            
        return f"Job ID: {job_id} (Status: ✅ COMPLETED)", formatted_ui, gr.Timer(active=False)
        
    elif current_status == "failed":
        return f"Job ID: {job_id} (Status: ❌ FAILED)", "Check worker terminal for errors.", gr.Timer(active=False)
    else:
        return f"Job ID: {job_id} (Status: ⏳ {current_status.upper()})", "Processing... Auto-updating...", gr.Timer(active=True)

# 2. Build the Enterprise UI
with gr.Blocks() as ui:
    gr.Markdown("# 🛰️ Project LinguaNote (Adaptive Engine)")
    gr.Markdown("Submit a YouTube URL. The AI will watch the video, adapt to the context, and build a custom report.")
    
    with gr.Row():
        url_input = gr.Textbox(label="YouTube URL", placeholder="Paste lecture link here...")
        submit_btn = gr.Button("Send to Cloud", variant="primary")
        
    with gr.Row():
        status_output = gr.Textbox(label="Cloud Status", interactive=False)
        
    transcript_output = gr.Textbox(label="AI Analysis", lines=15, interactive=False)
    
    auto_poller = gr.Timer(active=False)
    
    submit_btn.click(
        fn=submit_job, 
        inputs=url_input, 
        outputs=[status_output, transcript_output, auto_poller]
    )
    
    auto_poller.tick(
        fn=check_status, 
        inputs=status_output, 
        outputs=[status_output, transcript_output, auto_poller]
    )

if __name__ == "__main__":
    ui.launch(server_name="127.0.0.1", server_port=7860, theme=gr.themes.Monochrome())