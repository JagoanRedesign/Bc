# main.py
from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any
import asyncio
import json
import logging
from datetime import datetime
import aiohttp
from contextlib import asynccontextmanager
import os
from collections import defaultdict
import time
import uuid
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# ==================== KONFIGURASI ====================
API_KEY_SAYA = os.getenv('BROADCAST_API_KEY', 'kunci975635885rii7')

# Kecepatan: 10 pesan per detik (disesuaikan per tipe chat)
DELAY_BETWEEN_MESSAGES = 0.1  # 100ms = 10 pesan/detik (default)
DELAY_FOR_SUPERGROUP = 0.2    # 200ms = 5 pesan/detik untuk supergroup
DELAY_FOR_GROUP = 0.15        # 150ms = ~6-7 pesan/detik untuk group biasa
MAX_PER_RUN = 5000  # Maks 5000 pesan per run (ditingkatkan)
SAVE_INTERVAL = 50
MAX_RETRIES = 3
RATE_LIMIT_BUFFER = 1.5

# Timeout settings
BATCH_TIMEOUT = 300  # 5 menit per batch (ditingkatkan)

# Setup logging
log_dir = Path("logs")
log_dir.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_dir / 'broadcast.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ==================== DATA CLASSES ====================

class BroadcastJob(BaseModel):
    job_id: str
    bot_token: str
    admin_id: int
    mode: str = 'text'  # text, copy, forward
    message: Optional[str] = None
    caption: Optional[str] = None  # Untuk edit caption di mode copy
    copy_from_chat_id: Optional[int] = None
    copy_from_message_id: Optional[int] = None
    forward_from_chat_id: Optional[int] = None
    forward_from_message_id: Optional[int] = None
    targets: List[int]
    success_count: int = 0
    failed_count: int = 0
    skipped_count: int = 0  # Tambahan untuk chat yang di-skip
    retry_queue: List[Dict] = []
    total_targets: int = 0
    start_time: float = 0
    status: str = 'pending'
    current_index: int = 0
    created_at: float = 0
    last_save: float = 0
    speed: float = 10.0
    last_rate_limit_time: float = 0  # Track kapan terakhir kena rate limit

class BroadcastRequest(BaseModel):
    api_key: str
    target_ids: List[int]
    BOT_TOKEN: str
    ADMIN_ID: int
    mode: str = Field(default='text', description="Mode: text, copy, atau forward")
    message: Optional[str] = None
    caption: Optional[str] = None  # Optional caption untuk copy mode
    copy_from_chat_id: Optional[int] = None
    copy_from_message_id: Optional[int] = None
    forward_from_chat_id: Optional[int] = None
    forward_from_message_id: Optional[int] = None

class CancelRequest(BaseModel):
    api_key: str
    job_id: str

# ==================== STORAGE MANAGER ====================

class BroadcastStorage:
    def __init__(self, storage_dir: str = "broadcast_data"):
        self.storage_dir = Path(storage_dir)
        self.storage_dir.mkdir(exist_ok=True)
        self.jobs_file = self.storage_dir / "active_jobs.json"
        self.completed_file = self.storage_dir / "completed_jobs.json"
        self.metrics_file = self.storage_dir / "metrics.json"
        self._lock = asyncio.Lock()
        self._load_jobs()
    
    def _load_jobs(self):
        """Load jobs dari file JSON"""
        self.active_jobs: Dict[str, BroadcastJob] = {}
        self.completed_jobs: List[str] = []
        
        if self.jobs_file.exists():
            try:
                with open(self.jobs_file, 'r') as f:
                    data = json.load(f)
                    for job_id, job_data in data.items():
                        self.active_jobs[job_id] = BroadcastJob(**job_data)
                logger.info(f"Loaded {len(self.active_jobs)} active jobs")
            except Exception as e:
                logger.error(f"Error loading jobs: {e}")
        
        if self.completed_file.exists():
            try:
                with open(self.completed_file, 'r') as f:
                    self.completed_jobs = json.load(f)
            except:
                self.completed_jobs = []
    
    async def save_job(self, job: BroadcastJob):
        """Simpan job ke file"""
        async with self._lock:
            job.last_save = time.time()
            self.active_jobs[job.job_id] = job
            
            jobs_dict = {}
            for jid, j in self.active_jobs.items():
                jobs_dict[jid] = j.model_dump()  # Ganti dict() dengan model_dump()
            
            with open(self.jobs_file, 'w') as f:
                json.dump(jobs_dict, f, indent=2, default=str)
    
    async def save_all_jobs(self):
        """Simpan semua jobs"""
        async with self._lock:
            jobs_dict = {}
            for jid, j in self.active_jobs.items():
                jobs_dict[jid] = j.model_dump()
            
            with open(self.jobs_file, 'w') as f:
                json.dump(jobs_dict, f, indent=2, default=str)
    
    async def get_job(self, job_id: str) -> Optional[BroadcastJob]:
        return self.active_jobs.get(job_id)
    
    async def remove_job(self, job_id: str):
        async with self._lock:
            if job_id in self.active_jobs:
                job = self.active_jobs[job_id]
                job.status = 'completed'
                
                self.completed_jobs.append({
                    'job_id': job_id,
                    'completed_at': time.time(),
                    'total_targets': job.total_targets,
                    'success_count': job.success_count,
                    'failed_count': job.failed_count,
                    'skipped_count': job.skipped_count,
                    'duration': int(time.time() - job.start_time),
                    'mode': job.mode
                })
                
                del self.active_jobs[job_id]
                await self.save_all_jobs()
                
                # Simpan completed jobs
                with open(self.completed_file, 'w') as f:
                    json.dump(self.completed_jobs, f, indent=2)
    
    async def save_metrics(self, metrics: Dict):
        async with self._lock:
            existing = []
            if self.metrics_file.exists():
                with open(self.metrics_file, 'r') as f:
                    existing = json.load(f)
            
            existing.append(metrics)
            if len(existing) > 10000:
                existing = existing[-10000:]
            
            with open(self.metrics_file, 'w') as f:
                json.dump(existing, f, indent=2)

# ==================== BROADCAST MANAGER ====================

class BroadcastManager:
    def __init__(self, storage: BroadcastStorage):
        self.storage = storage
        self.running_jobs: Dict[str, asyncio.Task] = {}
        self.user_rate_limits: Dict[int, List[float]] = defaultdict(list)
        self.rate_limit_blacklist: Dict[int, float] = {}  # {chat_id: until_timestamp}
        self.global_rate_counter = 0
        self.global_rate_reset = time.time()
        self.consecutive_failures: Dict[int, int] = defaultdict(int)  # Track consecutive failures
        self._lock = asyncio.Lock()
    
    async def create_job(self, request: BroadcastRequest) -> str:
        """Buat job broadcast baru"""
        job_id = str(uuid.uuid4())
        
        job = BroadcastJob(
            job_id=job_id,
            bot_token=request.BOT_TOKEN,
            admin_id=request.ADMIN_ID,
            mode=request.mode,
            message=request.message,
            caption=request.caption,  # Simpan caption untuk copy mode
            copy_from_chat_id=request.copy_from_chat_id,
            copy_from_message_id=request.copy_from_message_id,
            forward_from_chat_id=request.forward_from_chat_id,
            forward_from_message_id=request.forward_from_message_id,
            targets=request.target_ids.copy(),
            total_targets=len(request.target_ids),
            start_time=time.time(),
            created_at=time.time(),
            status='pending',
            speed=10.0
        )
        
        await self.storage.save_job(job)
        return job_id
    
    async def start_job(self, job_id: str):
        """Mulai job broadcast"""
        job = await self.storage.get_job(job_id)
        if not job:
            raise ValueError(f"Job {job_id} not found")
        
        if job.status == 'running':
            raise ValueError(f"Job {job_id} is already running")
        
        job.status = 'running'
        job.start_time = time.time()
        await self.storage.save_job(job)
        
        task = asyncio.create_task(self._run_broadcast(job_id))
        self.running_jobs[job_id] = task
    
    async def cancel_job(self, job_id: str) -> bool:
        if job_id in self.running_jobs:
            self.running_jobs[job_id].cancel()
            del self.running_jobs[job_id]
        
        job = await self.storage.get_job(job_id)
        if job:
            job.status = 'cancelled'
            await self.storage.save_job(job)
            return True
        return False
    
    async def pause_job(self, job_id: str) -> bool:
        job = await self.storage.get_job(job_id)
        if job and job.status == 'running':
            job.status = 'paused'
            await self.storage.save_job(job)
            
            if job_id in self.running_jobs:
                self.running_jobs[job_id].cancel()
                del self.running_jobs[job_id]
            
            await self._send_admin_notification(
                job.bot_token, job.admin_id,
                f"⏸️ <b>Broadcast Paused</b>\n\n"
                f"Mode: {job.mode.upper()}\n"
                f"Progress: {job.success_count}/{job.total_targets}\n"
                f"Speed: 10 msg/detik"
            )
            return True
        return False
    
    async def resume_job(self, job_id: str) -> bool:
        job = await self.storage.get_job(job_id)
        if job and job.status == 'paused':
            job.status = 'running'
            await self.storage.save_job(job)
            
            task = asyncio.create_task(self._run_broadcast(job_id))
            self.running_jobs[job_id] = task
            
            await self._send_admin_notification(
                job.bot_token, job.admin_id,
                f"▶️ <b>Broadcast Resumed</b>\n\n"
                f"Mode: {job.mode.upper()}\n"
                f"Progress: {job.success_count}/{job.total_targets}"
            )
            return True
        return False
    
    async def _get_chat_delay(self, chat_id: int) -> float:
        """Kembalikan delay yang sesuai berdasarkan tipe chat"""
        if str(chat_id).startswith('-100'):  # Supergroup
            return DELAY_FOR_SUPERGROUP
        elif chat_id < 0:  # Group biasa
            return DELAY_FOR_GROUP
        else:  # Private chat
            return DELAY_BETWEEN_MESSAGES
    
    async def _check_rate_limit_blacklist(self, chat_id: int) -> bool:
        """Cek apakah chat sedang dalam blacklist rate limit"""
        if chat_id in self.rate_limit_blacklist:
            if time.time() < self.rate_limit_blacklist[chat_id]:
                return True
            else:
                del self.rate_limit_blacklist[chat_id]
        return False
    
    async def _check_global_rate_limit(self) -> float:
        now = time.time()
        
        if now - self.global_rate_reset >= 1.0:
            self.global_rate_counter = 0
            self.global_rate_reset = now
        
        if self.global_rate_counter >= 25:  # Maks 25 request per detik global
            return 0.04
        
        self.global_rate_counter += 1
        return 0
    
    async def _check_per_user_rate_limit(self, chat_id: int) -> float:
        now = time.time()
        user_history = self.user_rate_limits[chat_id]
        user_history = [t for t in user_history if now - t < 1.0]
        self.user_rate_limits[chat_id] = user_history
        
        # Limit berbeda berdasarkan tipe chat
        if str(chat_id).startswith('-100'):  # Supergroup
            max_per_second = 1
        elif chat_id < 0:  # Group
            max_per_second = 2
        else:  # Private
            max_per_second = 3
        
        if len(user_history) >= max_per_second:
            wait_time = 1.0 - (now - user_history[-1])
            if wait_time > 0:
                return wait_time + 0.05
        
        return 0
    
    async def _update_rate_limit(self, chat_id: int):
        now = time.time()
        self.user_rate_limits[chat_id].append(now)
        # Keep only last 10 entries
        if len(self.user_rate_limits[chat_id]) > 10:
            self.user_rate_limits[chat_id] = self.user_rate_limits[chat_id][-10:]
    
    async def _send_message(self, session: aiohttp.ClientSession, 
                           bot_token: str, chat_id: int, 
                           mode: str, **kwargs) -> tuple:
        """Kirim pesan sesuai mode (text/copy/forward)"""
        
        if mode == 'copy':
            # Copy message (bisa edit caption)
            url = f"https://api.telegram.org/bot{bot_token}/copyMessage"
            payload = {
                "chat_id": chat_id,
                "from_chat_id": kwargs.get('copy_from_chat_id'),
                "message_id": kwargs.get('copy_from_message_id')
            }
            # Optional: tambahkan caption baru
            if kwargs.get('caption'):
                payload['caption'] = kwargs['caption']
                payload['parse_mode'] = 'HTML'
                
        elif mode == 'forward':
            # Forward message (tanpa bisa edit)
            url = f"https://api.telegram.org/bot{bot_token}/forwardMessage"
            payload = {
                "chat_id": chat_id,
                "from_chat_id": kwargs.get('forward_from_chat_id'),
                "message_id": kwargs.get('forward_from_message_id')
            }
            
        else:  # text mode
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            payload = {
                "chat_id": chat_id,
                "text": kwargs.get('message'),
                "parse_mode": "HTML",
                "disable_web_page_preview": True
            }
        
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=15)) as response:
            status = response.status
            resp_json = await response.json()
            return status, resp_json
    
    async def _send_message_with_retry(self, session: aiohttp.ClientSession, 
                                       bot_token: str, chat_id: int, 
                                       mode: str, **kwargs) -> tuple:
        """Kirim pesan dengan retry mechanism"""
        for attempt in range(MAX_RETRIES):
            try:
                status, resp_json = await self._send_message(
                    session, bot_token, chat_id, mode, **kwargs
                )
                
                if status == 200:
                    # Reset consecutive failures on success
                    self.consecutive_failures[chat_id] = 0
                    return 200, resp_json, 0
                elif status == 429:
                    retry_after = resp_json.get('parameters', {}).get('retry_after', 30)
                    return 429, resp_json, retry_after
                elif status >= 500 and attempt < MAX_RETRIES - 1:
                    wait_time = 2 ** attempt
                    await asyncio.sleep(wait_time)
                    continue
                else:
                    self.consecutive_failures[chat_id] += 1
                    return status, resp_json, 0
                    
            except asyncio.TimeoutError:
                if attempt < MAX_RETRIES - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue
                return 408, {"error": "Timeout"}, 0
            except Exception as e:
                if attempt < MAX_RETRIES - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue
                return 500, {"error": str(e)}, 0
        
        return 500, {"error": "Max retries exceeded"}, 0
    
    async def _run_broadcast(self, job_id: str):
        """Proses broadcast utama dengan improved rate limit handling"""
        job = await self.storage.get_job(job_id)
        if not job or job.status != 'running':
            return
        
        logger.info(f"🚀 Starting broadcast job {job_id[:8]} - Mode: {job.mode} - Speed: 10 msg/sec")
        
        batch_start_time = time.time()
        sent_count = 0
        processed_in_batch = 0
        last_progress_log = 0
        consecutive_rate_limits = 0
        
        # Mode description
        mode_desc = {
            'text': 'Pesan Teks',
            'copy': 'Copy Message',
            'forward': 'Forward Message'
        }.get(job.mode, job.mode)
        
        await self._send_admin_notification(
            job.bot_token, job.admin_id,
            f"🚀 <b>Broadcast Dimulai</b>\n\n"
            f"Mode: {mode_desc}\n"
            f"Job ID: {job_id[:8]}\n"
            f"Total Target: {self._format_number(job.total_targets)} grup\n"
            f"Kecepatan: 10 pesan/detik\n"
            f"Estimasi: ~{int(job.total_targets / 10 / 60)} menit"
        )
        
        async with aiohttp.ClientSession() as session:
            while True:
                job = await self.storage.get_job(job_id)
                if not job or job.status != 'running':
                    break
                
                if job.current_index >= len(job.targets) and not job.retry_queue:
                    await self._finish_broadcast(job_id)
                    break
                
                if time.time() - batch_start_time > BATCH_TIMEOUT:
                    logger.info(f"Job {job_id[:8]} batch timeout, saving...")
                    job.status = 'paused'
                    await self.storage.save_job(job)
                    break
                
                # Get next target
                if job.retry_queue:
                    retry_item = job.retry_queue[0]
                    chat_id = retry_item['chat_id']
                    retry_count = retry_item['retry_count']
                else:
                    if job.current_index >= len(job.targets):
                        break
                    chat_id = job.targets[job.current_index]
                    retry_count = 0
                
                if not chat_id or chat_id == 0:
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    else:
                        job.current_index += 1
                    continue
                
                # Check blacklist
                if await self._check_rate_limit_blacklist(chat_id):
                    logger.warning(f"⏭️ Skip blacklisted chat {chat_id}")
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    else:
                        job.current_index += 1
                    job.skipped_count += 1
                    continue
                
                # Check consecutive failures
                if self.consecutive_failures[chat_id] >= 5:
                    logger.warning(f"⏭️ Skip chat {chat_id} due to {self.consecutive_failures[chat_id]} consecutive failures")
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    else:
                        job.current_index += 1
                    job.skipped_count += 1
                    continue
                
                # Rate limiting
                user_wait = await self._check_per_user_rate_limit(chat_id)
                if user_wait > 0:
                    await asyncio.sleep(user_wait)
                
                global_wait = await self._check_global_rate_limit()
                if global_wait > 0:
                    await asyncio.sleep(global_wait)
                
                # Kirim sesuai mode
                start_send = time.time()
                
                if job.mode == 'copy':
                    status, response, retry_after = await self._send_message_with_retry(
                        session, job.bot_token, chat_id, job.mode,
                        copy_from_chat_id=job.copy_from_chat_id,
                        copy_from_message_id=job.copy_from_message_id,
                        caption=job.caption  # Kirim caption jika ada
                    )
                elif job.mode == 'forward':
                    status, response, retry_after = await self._send_message_with_retry(
                        session, job.bot_token, chat_id, job.mode,
                        forward_from_chat_id=job.forward_from_chat_id,
                        forward_from_message_id=job.forward_from_message_id
                    )
                else:  # text mode
                    status, response, retry_after = await self._send_message_with_retry(
                        session, job.bot_token, chat_id, job.mode,
                        message=job.message
                    )
                
                send_time = time.time() - start_send
                await self._update_rate_limit(chat_id)
                
                # Handle response
                if status == 200:
                    job.success_count += 1
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    else:
                        job.current_index += 1
                    sent_count += 1
                    consecutive_rate_limits = 0
                    logger.debug(f"✅ {job.mode} to {chat_id} ({send_time:.2f}s)")
                    
                elif status == 429:
                    wait = retry_after * RATE_LIMIT_BUFFER
                    logger.warning(f"⚠️ Rate limit {chat_id}, wait {wait}s")
                    
                    # Jika wait terlalu lama, blacklist chat
                    if wait > 300:  # Lebih dari 5 menit
                        self.rate_limit_blacklist[chat_id] = time.time() + wait
                        logger.warning(f"🚫 Blacklist {chat_id} for {wait}s")
                        if retry_count > 0:
                            job.retry_queue.pop(0)
                        else:
                            job.current_index += 1
                        job.skipped_count += 1
                        consecutive_rate_limits = 0
                    else:
                        # Update last rate limit time
                        job.last_rate_limit_time = time.time()
                        consecutive_rate_limits += 1
                        
                        # Jika terlalu banyak rate limit, pause sebentar
                        if consecutive_rate_limits > 10:
                            logger.warning(f"Too many rate limits, pausing for 60s")
                            await asyncio.sleep(60)
                            consecutive_rate_limits = 0
                        
                        await self.storage.save_job(job)
                        await asyncio.sleep(wait)
                    continue
                    
                elif status in [408, 500, 502, 503, 504] and retry_count < MAX_RETRIES - 1:
                    if retry_count == 0:
                        job.current_index += 1
                    
                    job.retry_queue.append({
                        'chat_id': chat_id,
                        'retry_count': retry_count + 1,
                        'last_error': status,
                        'timestamp': time.time()
                    })
                    
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    
                    logger.warning(f"⚠️ Temp error {status} for {chat_id}, queued for retry")
                    
                else:
                    job.failed_count += 1
                    if retry_count > 0:
                        job.retry_queue.pop(0)
                    else:
                        job.current_index += 1
                    sent_count += 1
                    logger.error(f"❌ Failed to {chat_id}: {status} - {response.get('description', 'Unknown error')}")
                
                # Save progress
                processed_in_batch += 1
                if processed_in_batch >= SAVE_INTERVAL:
                    await self.storage.save_job(job)
                    processed_in_batch = 0
                    
                    progress_pct = round((job.success_count / job.total_targets) * 100, 1)
                    remaining = job.total_targets - job.success_count - job.failed_count - job.skipped_count
                    
                    # Hitung ETA berdasarkan kecepatan aktual
                    elapsed = time.time() - job.start_time
                    actual_speed = job.success_count / elapsed if elapsed > 0 else 10
                    eta_seconds = int(remaining / actual_speed) if remaining > 0 else 0
                    eta_minutes = eta_seconds // 60
                    
                    logger.info(f"📊 {job_id[:8]} - {job.success_count}/{job.total_targets} ({progress_pct}%) - ETA: {eta_minutes}m - Speed: {actual_speed:.1f} msg/s")
                    
                    if job.success_count - last_progress_log >= 500:  # Notify every 500 success
                        last_progress_log = job.success_count
                        await self._send_admin_notification(
                            job.bot_token, job.admin_id,
                            f"📊 <b>Broadcast Progress</b>\n\n"
                            f"Mode: {mode_desc}\n"
                            f"✅ Success: {self._format_number(job.success_count)}\n"
                            f"❌ Failed: {self._format_number(job.failed_count)}\n"
                            f"⏭️ Skipped: {self._format_number(job.skipped_count)}\n"
                            f"📈 Progress: {progress_pct}%\n"
                            f"⏳ Remaining: {self._format_number(remaining)}\n"
                            f"⚡ Speed: {actual_speed:.1f} msg/detik\n"
                            f"⏱️ ETA: ~{eta_minutes} menit"
                        )
                
                # Delay berdasarkan tipe chat
                delay = await self._get_chat_delay(chat_id)
                await asyncio.sleep(delay)
                
                if sent_count >= MAX_PER_RUN:
                    logger.info(f"Job {job_id[:8]} reached MAX_PER_RUN, pausing")
                    job.status = 'paused'
                    await self.storage.save_job(job)
                    break
        
        if job_id in self.running_jobs:
            del self.running_jobs[job_id]
        
        job = await self.storage.get_job(job_id)
        if job and job.status == 'paused' and job.current_index < len(job.targets):
            await asyncio.sleep(5)
            if job.status == 'paused':
                await self.resume_job(job_id)
    
    async def _finish_broadcast(self, job_id: str):
        """Selesaikan broadcast"""
        job = await self.storage.get_job(job_id)
        if not job:
            return
        
        duration = int(time.time() - job.start_time)
        minutes = duration // 60
        seconds = duration % 60
        success_rate = round((job.success_count / job.total_targets) * 100, 1) if job.total_targets > 0 else 0
        actual_speed = job.success_count / max(duration, 1)
        
        mode_name = {
            'text': 'Pesan Teks',
            'copy': 'Copy Message',
            'forward': 'Forward Message'
        }.get(job.mode, job.mode)
        
        logger.info(f"✅ Job {job_id[:8]} FINISHED: {job.success_count}/{job.total_targets} ({success_rate}%) in {minutes}m {seconds}s")
        
        laporan = f"""✅ <b>BROADCAST SELESAI</b>

📊 <b>STATISTIK PENGIRIMAN</b>
━━━━━━━━━━━━━━━━━━━━
📌 Mode : {mode_name}
📦 Total Target : {self._format_number(job.total_targets)} chat
✅ Berhasil : {self._format_number(job.success_count)}
❌ Gagal : {self._format_number(job.failed_count)}
⏭️ Skipped : {self._format_number(job.skipped_count)}
📈 Sukses Rate : {success_rate}%
━━━━━━━━━━━━━━━━━━━━
⏱️ <b>WAKTU EKSEKUSI</b>
 {minutes} menit {seconds} detik
⚡ Kecepatan Aktual : {actual_speed:.1f} msg/detik
━━━━━━━━━━━━━━━━━━━━
✨ <i>Broadcast telah selesai</i> ✨"""
        
        await self._send_admin_notification(job.bot_token, job.admin_id, laporan)
        
        # Simpan metrics
        await self.storage.save_metrics({
            'job_id': job_id,
            'mode': job.mode,
            'total_targets': job.total_targets,
            'success_count': job.success_count,
            'failed_count': job.failed_count,
            'skipped_count': job.skipped_count,
            'duration': duration,
            'speed': actual_speed,
            'completed_at': time.time()
        })
        
        await self.storage.remove_job(job_id)
    
    async def _send_admin_notification(self, bot_token: str, admin_id: int, text: str):
        try:
            async with aiohttp.ClientSession() as session:
                url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
                payload = {
                    "chat_id": admin_id,
                    "text": text,
                    "parse_mode": "HTML"
                }
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    pass
        except Exception as e:
            logger.error(f"Failed to send admin notification: {e}")
    
    def _format_number(self, num):
        if not num:
            return '0'
        return f"{num:,}".replace(',', '.')

# ==================== FASTAPI APP ====================

storage = BroadcastStorage()
manager = BroadcastManager(storage)

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("=" * 50)
    logger.info("TELEGRAM BROADCAST SERVICE v2.1 - FIXED")
    logger.info(f"Speed: 10 messages per second (adaptive)")
    logger.info("Modes: TEXT, COPY, FORWARD")
    logger.info("Features: Auto rate-limit handling, blacklist, adaptive delays")
    logger.info("=" * 50)
    
    # Resume jobs that were running
    for job_id, job in storage.active_jobs.items():
        if job.status == 'running' or job.status == 'paused':
            logger.info(f"Resuming job {job_id[:8]}...")
            asyncio.create_task(manager.start_job(job_id))
    yield
    
    logger.info("Shutting down, saving all jobs...")
    await storage.save_all_jobs()

app = FastAPI(title="Telegram Broadcast Service - Fixed Version", lifespan=lifespan)

# ==================== ENDPOINTS ====================

@app.get("/")
async def root():
    return {
        "message": "✅ Telegram Broadcast Service Active - FIXED VERSION",
        "version": "2.1",
        "speed": "10 messages per second (adaptive based on chat type)",
        "modes": {
            "text": "Kirim pesan teks baru",
            "copy": "Copy message dari chat lain (bisa edit caption)",
            "forward": "Forward message dari chat lain (tanpa edit)"
        },
        "features": [
            "Support 8000+ groups",
            "Adaptive speed based on chat type",
            "Auto rate-limit handling with blacklist",
            "Auto resume on restart",
            "Retry mechanism",
            "Pause & Resume",
            "Skip problematic chats"
        ]
    }

@app.post("/broadcast")
async def start_broadcast(request: BroadcastRequest, background_tasks: BackgroundTasks):
    """Start broadcast - mode: text, copy, atau forward"""
    try:
        if request.api_key != API_KEY_SAYA:
            raise HTTPException(status_code=403, detail="Invalid API Key")
        
        if not request.target_ids:
            raise HTTPException(status_code=400, detail="target_ids tidak boleh kosong")
        
        if len(request.target_ids) > 50000:
            raise HTTPException(status_code=400, detail="Maksimal 50000 target per broadcast")
        
        # Validasi berdasarkan mode
        if request.mode == 'copy':
            if not request.copy_from_chat_id or not request.copy_from_message_id:
                raise HTTPException(
                    status_code=400, 
                    detail="Mode copy memerlukan copy_from_chat_id dan copy_from_message_id"
                )
        elif request.mode == 'forward':
            if not request.forward_from_chat_id or not request.forward_from_message_id:
                raise HTTPException(
                    status_code=400,
                    detail="Mode forward memerlukan forward_from_chat_id dan forward_from_message_id"
                )
        else:  # text mode
            if not request.message:
                raise HTTPException(status_code=400, detail="Mode text memerlukan message")
        
        estimated_minutes = int(len(request.target_ids) / 10 / 60)
        
        job_id = await manager.create_job(request)
        background_tasks.add_task(manager.start_job, job_id)
        
        mode_display = {
            'text': 'Pesan Teks',
            'copy': 'Copy Message',
            'forward': 'Forward Message'
        }.get(request.mode, request.mode)
        
        return {
            "status": "success",
            "job_id": job_id,
            "mode": mode_display,
            "total_targets": len(request.target_ids),
            "speed": "10 messages/second (adaptive)",
            "estimated_time": f"~{estimated_minutes} minutes",
            "endpoint_status": f"/status/{job_id}"
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/status/{job_id}")
async def get_status(job_id: str):
    """Get broadcast status with improved ETA calculation"""
    job = await storage.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    
    progress_pct = round((job.success_count / job.total_targets) * 100, 2) if job.total_targets > 0 else 0
    elapsed = int(time.time() - job.start_time) if job.start_time > 0 else 0
    remaining = job.total_targets - job.success_count - job.failed_count - job.skipped_count
    
    # Hitung ETA berdasarkan kecepatan aktual
    if job.status == 'running' and job.success_count > 0 and elapsed > 0:
        actual_speed = job.success_count / elapsed
        eta_seconds = int(remaining / actual_speed) if remaining > 0 else 0
    else:
        actual_speed = 10
        eta_seconds = int(remaining / 10) if remaining > 0 else 0
    
    mode_display = {
        'text': 'Pesan Teks',
        'copy': 'Copy Message',
        'forward': 'Forward Message'
    }.get(job.mode, job.mode)
    
    return {
        "job_id": job_id,
        "status": job.status,
        "mode": mode_display,
        "speed": f"{actual_speed:.1f} msg/sec (adaptive)",
        "total_targets": job.total_targets,
        "success_count": job.success_count,
        "failed_count": job.failed_count,
        "skipped_count": job.skipped_count,
        "remaining": remaining,
        "progress_percent": progress_pct,
        "current_index": job.current_index,
        "retry_queue_size": len(job.retry_queue),
        "start_time": datetime.fromtimestamp(job.start_time).isoformat() if job.start_time else None,
        "elapsed_seconds": elapsed,
        "eta_minutes": eta_seconds // 60,
        "eta_seconds": eta_seconds % 60,
        "last_rate_limit": datetime.fromtimestamp(job.last_rate_limit_time).isoformat() if job.last_rate_limit_time else None
    }

@app.post("/cancel")
async def cancel_broadcast(request: CancelRequest):
    """Cancel broadcast job"""
    if request.api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    success = await manager.cancel_job(request.job_id)
    if not success:
        raise HTTPException(status_code=404, detail="Job not found")
    
    return {"status": "success", "message": f"Job {request.job_id} cancelled"}

@app.post("/pause/{job_id}")
async def pause_broadcast(job_id: str, api_key: str):
    """Pause broadcast job"""
    if api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    success = await manager.pause_job(job_id)
    if not success:
        raise HTTPException(status_code=404, detail="Job not found or not running")
    
    return {"status": "success", "message": f"Job {job_id} paused"}

@app.post("/resume/{job_id}")
async def resume_broadcast(job_id: str, api_key: str):
    """Resume broadcast job"""
    if api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    success = await manager.resume_job(job_id)
    if not success:
        raise HTTPException(status_code=404, detail="Job not found or not paused")
    
    return {"status": "success", "message": f"Job {job_id} resumed"}

@app.get("/active-jobs")
async def list_active_jobs(api_key: str):
    """List all active jobs"""
    if api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    jobs = []
    for job_id, job in storage.active_jobs.items():
        progress_pct = round((job.success_count / job.total_targets) * 100, 1) if job.total_targets > 0 else 0
        jobs.append({
            "job_id": job_id,
            "status": job.status,
            "mode": job.mode,
            "progress": f"{job.success_count}/{job.total_targets} ({progress_pct}%)",
            "created_at": datetime.fromtimestamp(job.created_at).isoformat()
        })
    
    return {"active_jobs": jobs, "total_active": len(jobs)}

@app.get("/rate-limits")
async def get_rate_limits(api_key: str):
    """Get current rate limit status"""
    if api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    return {
        "user_rate_limits": {str(k): len(v) for k, v in manager.user_rate_limits.items()},
        "rate_limit_blacklist": {str(k): datetime.fromtimestamp(v).isoformat() for k, v in manager.rate_limit_blacklist.items()},
        "consecutive_failures": dict(manager.consecutive_failures),
        "global_counter": manager.global_rate_counter,
        "global_reset_in": max(0, 1 - (time.time() - manager.global_rate_reset))
    }

@app.get("/metrics")
async def get_metrics(api_key: str):
    """Get broadcast metrics"""
    if api_key != API_KEY_SAYA:
        raise HTTPException(status_code=403, detail="Invalid API Key")
    
    metrics_file = Path("broadcast_data/metrics.json")
    if metrics_file.exists():
        with open(metrics_file, 'r') as f:
            metrics = json.load(f)
        return {"metrics": metrics[-100:]}  # Return last 100 metrics
    return {"metrics": []}

# ==================== RUN SERVER ====================

if __name__ == "__main__":
    import uvicorn
    
    print("=" * 60)
    print("🚀 TELEGRAM BROADCAST SERVICE v2.1 - FIXED")
    print("=" * 60)
    print("⚡ Speed: Adaptive (5-10 messages per second)")
    print("📝 Modes:")
    print("   1. TEXT   - Kirim pesan teks baru")
    print("   2. COPY   - Copy message (bisa edit caption)")
    print("   3. FORWARD - Forward message (tanpa edit)")
    print("=" * 60)
    print("🔧 FIXES APPLIED:")
    print("   ✅ Better rate limit handling")
    print("   ✅ Auto-skip problematic chats")
    print("   ✅ Adaptive speed per chat type")
    print("   ✅ Blacklist for excessive rate limits")
    print("   ✅ Improved ETA calculation")
    print("=" * 60)
    print("📊 ESTIMASI UNTUK 8000 GRUP: ~13-16 menit")
    print("=" * 60)
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="info",
        timeout_keep_alive=30
    )
