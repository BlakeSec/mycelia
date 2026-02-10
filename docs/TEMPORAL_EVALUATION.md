# Temporal Framework Evaluation for Mycelia

**Date**: 2026-02-10
**Status**: Technical Evaluation
**Scope**: Full analysis of migrating Mycelia's job/worker system to Temporal.io

---

## Table of Contents

1. [Executive Summary](#executive-summary)
2. [How Mycelia Works Today](#how-mycelia-works-today)
3. [What is Temporal](#what-is-temporal)
4. [How Temporal Would Map to Mycelia](#how-temporal-would-map-to-mycelia)
5. [Benefits](#benefits)
6. [Drawbacks & Risks](#drawbacks--risks)
7. [Side-by-Side Comparison](#side-by-side-comparison)
8. [Implementation Plan](#implementation-plan)
9. [Verdict](#verdict)

---

## Executive Summary

Mycelia currently uses **BullMQ (Redis)** for job queues in TypeScript, a custom **Python FastAPI worker server** for ML tasks, a **Python daemon** polling loop for ingestion, and a **MongoDB claim-based** pattern for STT/diarization worker coordination. This is spread across 4 separate execution models with no unified orchestration.

**Temporal** would replace all of these with a single workflow-orchestration paradigm: durable, fault-tolerant workflows with automatic retries, timeouts, and full execution history. It would unify the scattered coordination logic, but at the cost of operational complexity (running a Temporal Server cluster) and a learning curve.

**Bottom line**: Temporal is a strong fit for Mycelia's multi-step audio processing pipeline, but the migration is significant. It is most worth it if you plan to scale, need reliable long-running pipelines, or are struggling with failure recovery and visibility in the current system. For a single-user/small deployment, the current BullMQ+daemon approach is simpler to operate.

---

## How Mycelia Works Today

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         CURRENT ARCHITECTURE                            │
└─────────────────────────────────────────────────────────────────────────┘

   ┌──────────────────────┐
   │  Deno/TS Backend     │
   │  (Express + BullMQ)  │
   │                      │
   │  - API Routes        │
   │  - BullMQ Workers    │──────────┐
   │  - WebSocket events  │          │
   │  - Redis Pub/Sub     │          │
   └──────────┬───────────┘          │
              │                      │ HTTP POST /jobs/{type}
              │ enqueueJob()         │
              ▼                      ▼
   ┌──────────────────┐    ┌─────────────────────┐
   │  Redis            │    │  Python FastAPI      │
   │  (BullMQ Queues)  │    │  worker_server.py    │
   │  - jobs-vad       │    │  - POST /jobs/vad    │
   │  - jobs-stt       │    │  - POST /jobs/trans  │
   │  - jobs-diariz    │    │  - POST /jobs/diariz │
   │  - jobs-ingest    │    └─────────────────────┘
   │  - jobs-hist      │
   │  - jobs-summary   │    ┌─────────────────────┐
   └──────────────────┘    │  Python Daemon       │
                           │  daemon.py           │
   ┌──────────────────┐    │  (polling loop)      │
   │  MongoDB          │    │  - import files      │
   │  - source_files   │    │  - ingest sources    │
   │  - audio_chunks   │◄───│  - run VAD           │
   │  - transcriptions │    │  - backfill metadata │
   │  - diarizations   │    └─────────────────────┘
   │  - objects         │
   └──────────────────┘    ┌─────────────────────┐
                           │  Python Workers       │
                           │  stt.py              │
                           │  diarization_worker  │
                           │  (standalone scripts) │
                           │  - claim via MongoDB  │
                           │  - process batches    │
                           │  - release on error   │
                           └─────────────────────┘
```

### Four Separate Execution Models

#### 1. BullMQ Job Queue (TypeScript)
- **Location**: `backend/app/lib/jobs/`
- **Queue**: Redis-backed BullMQ queues, one per job type
- **Workers**: TypeScript workers started with the server process
- **Job types**: `vad`, `transcription`, `diarization`, `ingestion`, `histRecalculation`, `summarization`
- **Pattern**: Enqueue via API → BullMQ worker picks up → either runs TS logic (hist, summarization) or HTTP-calls Python worker
- **Retry**: 3 attempts, exponential backoff (2s, 4s, 8s)
- **Progress**: Redis Streams + WebSocket pub/sub
- **Limitations**: Fire-and-forget; no multi-step workflow orchestration; TS worker just delegates to Python with a single HTTP call

#### 2. Python Daemon (Polling Loop)
- **Location**: `python/daemon.py`
- **Pattern**: `while True: main(); sleep(10)`
- **Steps per cycle**:
  1. Import new files from configured sources (filesystem, Apple Voice Memos, Google Drive, SSH)
  2. Ingest missing sources (upload + chunk audio to MongoDB) — limited to 20/cycle
  3. Backfill device metadata — limited to 50/cycle
  4. Run Voice Activity Detection — limited to 1000 chunks/cycle
- **Error handling**: try/except per step, logs error, continues
- **Limitations**: No persistence of cycle state; no retry of individual failed items within a cycle; no visibility into what's running; rate-limited by hardcoded limits

#### 3. Standalone Python Workers (Claim-based)
- **Location**: `python/stt.py`, `python/diarization_worker.py`
- **Pattern**: Query MongoDB for unclaimed work → claim chunks (set `processing_by` field) → process → mark done → release on error
- **Concurrency**: Manual `ThreadPoolExecutor` with configurable `max_workers`
- **Coordination**: MongoDB atomic `updateMany` with `processing_by: None` filter acts as distributed lock
- **Batch logic**: Group audio chunks into "sequences" by original_id and temporal proximity, process sequences as units
- **Limitations**: Custom claim/release logic is fragile (stale claims if worker crashes); no automatic retry; no centralized visibility

#### 4. Processor Resource (Backend Claim Pattern)
- **Location**: `backend/app/lib/processors/core.server.ts`
- **Pattern**: Claim batch of documents via Redlock → mark as `in-progress` → worker processes → acknowledge done/failed
- **Used by**: Generic document processing (not heavily used yet)
- **Limitations**: Yet another coordination pattern; duplicates the MongoDB claim logic from Python side

### Current Data Flow: Full Audio Pipeline

```
Source Files (disk)
    │
    ▼ daemon.py: discover()
source_files collection (ingested=false)
    │
    ▼ daemon.py: ingest_source()
    │  Split to 10s Opus chunks via ffmpeg
    │
audio_chunks collection (vad=null)
    │
    ▼ daemon.py/jobs: run_voice_activity_detection()
    │  Silero VAD model → vad.has_speech, vad.prob
    │
audio_chunks (vad.has_speech=true, transcribed_at=null)
    │
    ▼ stt.py: process_speech_sequences()
    │  Group into sequences → claim → send to Whisper server → store transcript
    │
transcriptions collection
    │
    ▼ diarization_worker.py: process_diarization_sequences()
    │  Group into sequences → claim → combine to WAV → send to diarization server → store segments
    │
diarizations collection
    │
    ▼ convos/core.py: process_conversation_chunk()
    │  Group utterances → LLM segmentation → LLM summarization → create objects
    │
objects collection (conversations, entities, relationships)
```

---

## What is Temporal

[Temporal](https://temporal.io/) is a **durable execution platform** for writing reliable distributed applications. Core concepts:

### Key Concepts

| Concept | Description |
|---------|-------------|
| **Workflow** | A function that orchestrates a sequence of steps. Durable — survives crashes, restarts, deploys. Has full execution history. |
| **Activity** | A single unit of work (API call, DB query, ML inference). Can timeout, retry, heartbeat. |
| **Worker** | A process that polls Temporal Server for tasks and executes Workflow/Activity code. |
| **Task Queue** | Named queue that routes work to workers. Workers register on task queues. |
| **Signal** | Async message sent to a running workflow (e.g., "cancel", "update config"). |
| **Query** | Synchronous read of workflow state (e.g., "what's the progress?"). |
| **Child Workflow** | A workflow started by another workflow. Useful for fan-out/fan-in. |
| **Schedule** | Cron-like scheduling for workflows. |
| **Temporal Server** | Cluster that manages workflow state, history, task routing. Requires PostgreSQL/MySQL/Cassandra + Elasticsearch (optional). |

### How Temporal Works

```
┌─────────────┐     Start Workflow      ┌──────────────────┐
│  Your App   │ ──────────────────────► │  Temporal Server  │
│  (Client)   │                         │  (Cluster)        │
└─────────────┘                         │  - History        │
                                        │  - Task Routing   │
                                        │  - Timers         │
                                        └──────┬───────────┘
                                               │
                              Poll for tasks   │  Dispatch
                              ┌────────────────┘
                              ▼
                    ┌──────────────────┐
                    │  Worker Process   │
                    │  - Workflows     │
                    │  - Activities    │
                    │  Heartbeat ──────┼──► Temporal Server
                    └──────────────────┘
```

1. Client starts a Workflow by calling Temporal Server
2. Temporal Server persists workflow state and schedules first task
3. Worker polls Task Queue, receives workflow task, executes step
4. At each `await activity(...)`, Temporal persists the result in history
5. If worker crashes mid-activity, Temporal re-dispatches the activity to another worker
6. Workflow code replays from history (deterministic replay) — your orchestration logic is durable

### Language SDKs

Temporal has official SDKs for: **TypeScript**, **Python**, **Go**, **Java**, **.NET**

Both TypeScript and Python SDKs are production-ready — this is a good fit for Mycelia's dual-language setup.

---

## How Temporal Would Map to Mycelia

### Workflow Mapping

#### 1. Audio Ingestion Pipeline Workflow

The daemon's polling loop becomes a scheduled Temporal workflow:

```python
# Current (daemon.py):
while True:
    import_new_files()
    ingests_missing_sources(limit=20)
    backfill_device_info(limit=50)
    run_voice_activity_detection(limit=1000)
    sleep(10)

# Temporal Workflow:
@workflow.defn
class AudioIngestionPipeline:
    @workflow.run
    async def run(self):
        # Step 1: Discover new files
        new_files = await workflow.execute_activity(
            discover_new_files,
            start_to_close_timeout=timedelta(minutes=5),
        )

        # Step 2: Ingest each source (fan-out)
        for source in new_files:
            await workflow.execute_activity(
                ingest_source,
                args=[source],
                start_to_close_timeout=timedelta(minutes=10),
                retry_policy=RetryPolicy(maximum_attempts=3),
                heartbeat_timeout=timedelta(seconds=30),
            )

        # Step 3: Run VAD on new chunks
        pending_chunks = await workflow.execute_activity(
            get_pending_vad_chunks,
            start_to_close_timeout=timedelta(minutes=1),
        )

        # Process in batches
        for batch in chunk_list(pending_chunks, 100):
            await workflow.execute_activity(
                run_vad_batch,
                args=[batch],
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=timedelta(seconds=30),
            )

        # Step 4: Backfill device info
        await workflow.execute_activity(
            backfill_device_info,
            start_to_close_timeout=timedelta(minutes=5),
        )
```

**Scheduled**: Use Temporal Schedules to run every 30s–5min (replaces `while True + sleep`).

#### 2. Speech-to-Text Workflow

The standalone `stt.py` claim-based worker becomes a child workflow:

```python
# Current (stt.py):
for sequence in get_speech_sequences(limit=batch_size):
    claim_sequence(sequence, worker_id)      # MongoDB atomic update
    transcribe_sequence(sequence, server_url) # HTTP to Whisper
    mark_as_transcribed(sequence)             # MongoDB update
    # On error: release_sequence()

# Temporal Workflow:
@workflow.defn
class TranscriptionWorkflow:
    @workflow.run
    async def run(self, sequence_ids: list[str]):
        for seq_id in sequence_ids:
            # No manual claim needed — Temporal guarantees exactly-once
            await workflow.execute_activity(
                transcribe_sequence,
                args=[seq_id],
                start_to_close_timeout=timedelta(minutes=5),
                heartbeat_timeout=timedelta(seconds=60),
                retry_policy=RetryPolicy(
                    maximum_attempts=3,
                    backoff_coefficient=2.0,
                ),
            )
```

**Key difference**: No more `processing_by` claim field in MongoDB. Temporal's task routing ensures only one worker processes each activity. If the worker crashes, Temporal automatically retries on another worker.

#### 3. Diarization Workflow

Same pattern as STT — the claim/release logic disappears:

```python
@workflow.defn
class DiarizationWorkflow:
    @workflow.run
    async def run(self, sequence_ids: list[str]):
        results = []
        for seq_id in sequence_ids:
            result = await workflow.execute_activity(
                diarize_sequence,
                args=[seq_id],
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=timedelta(seconds=60),
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
            results.append(result)
        return results
```

#### 4. Full Pipeline Workflow (End-to-End)

The biggest win — a single workflow orchestrating the entire audio pipeline:

```python
@workflow.defn
class FullAudioPipelineWorkflow:
    """Process a source file from discovery to conversations."""

    @workflow.run
    async def run(self, source_id: str):
        # Step 1: Ingest source (split to chunks)
        chunk_ids = await workflow.execute_activity(
            ingest_source,
            args=[source_id],
            start_to_close_timeout=timedelta(minutes=30),
            heartbeat_timeout=timedelta(minutes=1),
        )

        # Step 2: Run VAD on all chunks
        vad_results = await workflow.execute_activity(
            run_vad_for_chunks,
            args=[chunk_ids],
            start_to_close_timeout=timedelta(minutes=30),
            heartbeat_timeout=timedelta(seconds=30),
        )

        speech_chunk_ids = [r["id"] for r in vad_results if r["has_speech"]]
        if not speech_chunk_ids:
            return {"status": "no_speech", "chunks": len(chunk_ids)}

        # Step 3: Transcribe (fan-out by sequence)
        sequences = await workflow.execute_activity(
            build_speech_sequences,
            args=[speech_chunk_ids],
            start_to_close_timeout=timedelta(minutes=1),
        )

        transcription_handles = []
        for seq in sequences:
            handle = await workflow.start_child_workflow(
                TranscriptionWorkflow,
                args=[seq],
                id=f"transcribe-{source_id}-{seq['index']}",
            )
            transcription_handles.append(handle)

        await asyncio.gather(*[h.result() for h in transcription_handles])

        # Step 4: Diarization (fan-out by sequence)
        diarization_handles = []
        for seq in sequences:
            handle = await workflow.start_child_workflow(
                DiarizationWorkflow,
                args=[seq],
                id=f"diarize-{source_id}-{seq['index']}",
            )
            diarization_handles.append(handle)

        await asyncio.gather(*[h.result() for h in diarization_handles])

        # Step 5: Conversation extraction
        await workflow.execute_activity(
            extract_conversations,
            args=[source_id],
            start_to_close_timeout=timedelta(minutes=15),
        )

        return {"status": "completed", "chunks": len(chunk_ids)}
```

#### 5. Summarization / LLM Processing Workflows

The BullMQ summarization job becomes a Temporal workflow:

```typescript
// Current (summarization.ts + BullMQ):
export async function processSummarizationJob(job: Job<JobData>) {
  // fetch transcripts → call LLM → create object
}

// Temporal Workflow (TypeScript SDK):
export async function summarizationWorkflow(input: SummarizationInput): Promise<SummarizationResult> {
  const transcripts = await executeActivity(fetchTranscripts, {
    args: [input.start, input.end],
    startToCloseTimeout: '2m',
  });

  const summary = await executeActivity(callLLM, {
    args: [transcripts, input.prompt, input.model],
    startToCloseTimeout: '5m',
    retry: { maximumAttempts: 3 },
  });

  const objectId = await executeActivity(createSummaryObject, {
    args: [summary, input],
    startToCloseTimeout: '30s',
  });

  return { objectId, summary: summary.text };
}
```

### Task Queue Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                    TEMPORAL ARCHITECTURE                          │
└──────────────────────────────────────────────────────────────────┘

   ┌──────────────┐    Start/Signal/Query    ┌──────────────────┐
   │  Deno/TS     │ ──────────────────────► │  Temporal Server  │
   │  Backend     │ ◄────────────────────── │  (+ PostgreSQL)   │
   │  (API only)  │    Results/Status        │                  │
   └──────────────┘                          └────────┬─────────┘
                                                      │
                        ┌─────────────────────────────┼──────────────┐
                        │                             │              │
                        ▼                             ▼              ▼
               ┌─────────────────┐         ┌──────────────┐  ┌──────────────┐
               │ Python Worker   │         │ TS Worker    │  │ Python Worker│
               │ Task Queue:     │         │ Task Queue:  │  │ Task Queue:  │
               │ "audio-process" │         │ "ts-tasks"   │  │ "ml-heavy"   │
               │                 │         │              │  │              │
               │ Activities:     │         │ Activities:  │  │ Activities:  │
               │ - ingest_source │         │ - fetchTrans │  │ - run_vad    │
               │ - build_seqs   │         │ - callLLM    │  │ - transcribe │
               │ - extract_convs│         │ - createObj  │  │ - diarize    │
               └─────────────────┘         └──────────────┘  └──────────────┘
                        │                         │                  │
                        ▼                         ▼                  ▼
                   ┌──────────┐             ┌──────────┐      ┌──────────┐
                   │ MongoDB  │             │ MongoDB  │      │ STT/Diar │
                   └──────────┘             └──────────┘      │ Servers  │
                                                              └──────────┘
```

**Task Queues:**
- `audio-processing` — Python workers handling ingestion, sequence building, conversation extraction
- `ml-heavy` — Python workers with GPU access for VAD, STT, diarization (can be separate machines)
- `ts-tasks` — TypeScript workers for LLM calls, summarization, histogram recalculation, MongoDB operations

---

## Benefits

### 1. Unified Orchestration (HIGH VALUE)

**Current**: 4 separate execution models (BullMQ, daemon loop, claim-based workers, processor resource)
**Temporal**: Single workflow paradigm for everything

**Impact**: No more coordinating between `daemon.py` cycles, BullMQ job types, standalone STT/diarization scripts, and the processor resource. One model to reason about.

### 2. Durable Execution & Automatic Recovery (HIGH VALUE)

**Current**:
- Daemon crash → cycle restarts from scratch, partial progress lost
- STT worker crash → stale `processing_by` claims in MongoDB until manually cleaned up (`cleanup_claims.py` exists for this reason)
- BullMQ job failure → 3 retries then abandoned; no workflow-level retry

**Temporal**:
- Worker crash mid-activity → Temporal automatically retries the activity on another worker
- Server restart → All workflows resume exactly where they left off
- No stale claims — Temporal owns task routing
- Activity-level retry policies (attempts, backoff, timeout) are declarative

### 3. End-to-End Pipeline Visibility (HIGH VALUE)

**Current**:
- BullMQ: Can query job status via API, Redis CLI, or Bull Board
- Daemon: Only log files
- STT/diarization: tqdm progress bars in terminal + rotating log files
- No unified view of "where is file X in the pipeline?"

**Temporal**:
- Temporal Web UI shows every workflow, its state, history, and current position
- Can query any workflow: "What step is source file X at?"
- Full event history: every activity start/complete/fail with timestamps and inputs/outputs
- Searchable by custom attributes (e.g., `source_id`, `original_id`)

### 4. Eliminates Custom Claim/Release Logic (MEDIUM VALUE)

**Current** (`lib/worker.py`):
```python
def claim_chunks(chunk_ids, worker_id):
    result = call_resource('mongo', {
        "action": "updateMany",
        "query": {'_id': {'$in': chunk_ids}, 'processing_by': None},
        "update": {'$set': {'processing_by': worker_id}},
    })
    return result['modifiedCount'] == len(chunk_ids)

def release_chunks(chunk_ids, worker_id):
    # Must remember to call on error!
    call_resource('mongo', {
        "action": "updateMany",
        "query": {'_id': {'$in': chunk_ids}, 'processing_by': worker_id},
        "update": {'$set': {'processing_by': None}},
    })
```

**Temporal**: This entire pattern disappears. Temporal guarantees at-most-once execution per activity. No `processing_by` field needed.

### 5. Native Multi-Language Support (MEDIUM VALUE)

**Current**: TypeScript BullMQ → HTTP POST → Python FastAPI (custom protocol)
**Temporal**: Both TypeScript and Python workers natively connect to Temporal Server. Workflows in one language can invoke activities in another via Task Queues.

### 6. Built-in Scheduling (LOW-MEDIUM VALUE)

**Current**: `while True: main(); sleep(10)` in daemon.py
**Temporal**: `Schedule` API with cron expressions, calendar specs, overlap policies, and pause/resume.

### 7. Cancellation & Signals (LOW-MEDIUM VALUE)

**Current**: No clean way to cancel a running pipeline or send configuration updates
**Temporal**: Workflows can receive Signals (async messages) and support Cancellation scopes. E.g., "cancel all processing for source X" or "pause ingestion".

---

## Drawbacks & Risks

### 1. Operational Complexity (HIGH RISK)

**Current infrastructure**: Redis + MongoDB
**Temporal adds**: Temporal Server cluster (1-3 nodes minimum) + PostgreSQL (for Temporal's own persistence) + optional Elasticsearch (for visibility/search)

This is a significant addition to the deployment stack. Temporal Server is a stateful distributed system that needs:
- PostgreSQL database (separate from your app data)
- Configuration and monitoring
- Version upgrades
- Resource allocation (CPU, memory)

**Mitigation**: Temporal Cloud (managed SaaS) eliminates server management, but costs ~$200+/month for production use. For development, a single `temporal server start-dev` is easy.

### 2. Learning Curve (MEDIUM RISK)

Temporal's programming model has important constraints:
- **Workflow code must be deterministic** — no random(), no direct I/O, no system clock
- All side effects must go through Activities
- Understanding replay semantics takes time
- Versioning workflows during migration requires care
- Debugging replay failures can be confusing initially

**Impact**: Every developer touching the pipeline code needs to learn Temporal's model.

### 3. Migration Effort (HIGH EFFORT)

Migrating is not a drop-in replacement. It requires:
- Refactoring daemon.py into Workflow + Activities
- Refactoring stt.py sequence processing into Activities (removing claim logic)
- Refactoring diarization_worker.py similarly
- Replacing BullMQ queue/worker code with Temporal client/worker
- Updating API routes to start Temporal workflows instead of enqueueJob()
- Updating WebSocket progress to use Temporal Queries instead of Redis Streams
- Setting up Temporal Server infrastructure
- Integration testing the entire pipeline

**Estimate**: 3-6 weeks of focused effort for a single developer, depending on familiarity with Temporal.

### 4. Latency for Simple Jobs (LOW RISK)

Temporal adds a persistence round-trip for every activity dispatch (~5-20ms to PostgreSQL). For the audio pipeline where each step takes seconds to minutes, this is negligible. But for very lightweight jobs (like histogram recalculation), it's slightly more overhead than BullMQ's in-memory Redis approach.

### 5. Over-engineering for Single-User (MEDIUM RISK)

If Mycelia is deployed as a single-user personal tool, the current system's failure modes (stale claims, daemon restart) are manageable with manual intervention. Temporal's full durability guarantees are most valuable at scale with multiple users/workers.

### 6. Dependency on Temporal Server Availability

If Temporal Server goes down, no workflows execute. Current system: if Redis goes down BullMQ stops, but daemon.py and standalone workers continue (they use MongoDB directly). With Temporal, everything stops.

---

## Side-by-Side Comparison

| Aspect | Current (BullMQ + Daemon + Claim) | Temporal |
|--------|-----------------------------------|----------|
| **Job orchestration** | BullMQ (single-step jobs only) | Workflows (multi-step, durable) |
| **Daemon loop** | `while True: sleep(10)` | Temporal Schedule |
| **Worker coordination** | MongoDB `processing_by` claims | Temporal Task Queue routing |
| **Retry policy** | BullMQ: 3 attempts; daemon: none; STT/diarization: none | Declarative per-activity retry policies |
| **Failure recovery** | Manual (stale claims, restart daemon) | Automatic (workflow resumes from last checkpoint) |
| **Progress tracking** | Redis Streams + WebSocket | Temporal Queries + Web UI |
| **Pipeline visibility** | Log files + BullMQ dashboard | Temporal Web UI (full event history) |
| **Multi-language** | HTTP bridge (TS→Python) | Native TS + Python SDKs |
| **Cancellation** | BullMQ: obliterate queue; daemon: kill process | Workflow cancellation + scopes |
| **Scheduling** | sleep(10) loop | Cron, calendar, interval schedules |
| **Infrastructure** | Redis | Temporal Server + PostgreSQL |
| **Complexity** | Low-medium (but scattered) | Medium-high (but unified) |
| **Operational overhead** | Redis monitoring | Temporal Server cluster management |
| **Fan-out/fan-in** | ThreadPoolExecutor (manual) | Child Workflows (managed) |
| **Exactly-once semantics** | No (at-least-once with manual dedup) | Yes (per workflow ID) |
| **Long-running jobs** | BullMQ timeout → fail; daemon: no limit | Workflow runs forever; activities have heartbeat timeouts |
| **Testing** | Unit tests per component | Temporal test framework (time-skipping, replay) |

---

## Implementation Plan

If you decide to proceed, here is a phased approach:

### Phase 0: Setup & Proof of Concept (1 week)

**Goal**: Get Temporal running, prove it works with one workflow.

1. **Install Temporal CLI** for local development:
   ```bash
   # Install Temporal CLI
   curl -sSf https://temporal.download/cli.sh | sh
   # Start development server (in-memory, no external deps)
   temporal server start-dev
   ```

2. **Add Temporal Python SDK**:
   ```bash
   # In python/pyproject.toml
   uv add temporalio
   ```

3. **Add Temporal TypeScript SDK** (if TS workflows needed):
   ```bash
   # In backend/
   deno add @temporalio/client @temporalio/worker @temporalio/workflow @temporalio/activity
   ```
   *Note: Temporal TS SDK uses Node.js. Deno compatibility may require `npm:` specifiers or a separate Node.js worker process.*

4. **Create a proof-of-concept** — migrate the VAD job:
   - Define `VadActivity` in Python (wraps existing `run_voice_activity_detection`)
   - Define `VadWorkflow` that calls the activity
   - Start a Python Temporal Worker
   - Start workflow from TS backend via Temporal Client
   - Verify it works end-to-end

### Phase 1: Replace Daemon with Scheduled Workflow (1-2 weeks)

**Goal**: Eliminate daemon.py, replace with durable workflow.

1. Create `AudioIngestionPipelineWorkflow` (Python)
2. Create activities: `discover_files`, `ingest_source`, `run_vad_batch`, `backfill_device_info`
3. Set up a Temporal Schedule to run the workflow every 30-60 seconds
4. Add heartbeat to long-running activities (ingestion, VAD)
5. Test failure recovery: kill worker mid-activity, verify it resumes
6. Remove `daemon.py`

### Phase 2: Replace STT Claim Workers (1-2 weeks)

**Goal**: Eliminate MongoDB claim pattern for STT.

1. Create `TranscriptionWorkflow` (Python)
2. Create activities: `build_speech_sequences`, `transcribe_sequence`, `mark_transcribed`
3. Remove `processing_by` claim logic from `stt.py`
4. Create a parent workflow or schedule that periodically starts TranscriptionWorkflows for pending work
5. Test with multiple workers on `ml-heavy` task queue
6. Decommission standalone `stt.py` script

### Phase 3: Replace Diarization Claim Workers (1 week)

**Goal**: Same as Phase 2 but for diarization.

1. Create `DiarizationWorkflow` (Python)
2. Create activities: `build_diarization_sequences`, `diarize_sequence`, `mark_diarized`
3. Remove claim logic from `diarization_worker.py`
4. Decommission standalone `diarization_worker.py`

### Phase 4: Replace BullMQ with Temporal for TS Jobs (1-2 weeks)

**Goal**: Eliminate BullMQ and Redis job queues.

1. Create `SummarizationWorkflow` (TypeScript or Python)
2. Create `HistRecalculationWorkflow` (TypeScript)
3. Update API routes: replace `enqueueJob()` with Temporal Client `workflow.start()`
4. Update progress tracking: replace Redis Streams with Temporal Queries
5. Update WebSocket integration to poll Temporal instead of Redis pub/sub
6. Remove BullMQ dependency, `lib/jobs/` directory, and `lib/queues.ts`
7. Optionally remove Redis entirely if not used elsewhere (Redis is still used for general caching and Redlock)

### Phase 5: Full Pipeline Workflow (1 week)

**Goal**: End-to-end orchestration per source file.

1. Create `FullAudioPipelineWorkflow` that chains: ingest → VAD → STT → diarization → conversation extraction
2. Each new source file triggers one pipeline workflow
3. Use workflow ID = source file ID for deduplication
4. Enable the Temporal Web UI for pipeline monitoring

### Phase 6: Production Infrastructure (1-2 weeks)

**Goal**: Production-grade Temporal deployment.

**Option A: Self-hosted**
- Deploy Temporal Server (docker-compose or Kubernetes)
- Set up PostgreSQL for Temporal persistence
- Configure Temporal namespaces, retention policies
- Set up monitoring (Temporal metrics → Prometheus → Grafana)

**Option B: Temporal Cloud**
- Create Temporal Cloud account
- Configure namespace
- Point workers to cloud endpoint
- Set up mTLS certificates

---

## Verdict

### When Temporal IS Worth It

- You plan to **scale to multiple users** or deploy on multiple machines
- You are **frustrated with failure recovery** (stale claims, crashed daemons, lost progress)
- You want **end-to-end visibility** into the audio pipeline ("where is file X?")
- You are adding **more complex multi-step workflows** (the Processing & Artifacts design doc suggests this)
- You want to **eliminate the custom claim/release coordination code**
- You need **reliable scheduling** beyond `sleep(10)` loops

### When Temporal is NOT Worth It

- Mycelia stays a **single-user personal tool** with one machine
- The current system **works well enough** and failures are rare/manageable
- You don't want to **add PostgreSQL + Temporal Server** to your deployment
- The team is **small** and the learning curve isn't justified
- **Cost** of Temporal Cloud is a concern for a personal project

### Recommendation

**Short term**: Keep the current system but consider incremental improvements:
- Add a simple health-check/monitoring page for daemon, STT, diarization workers
- Add automatic stale-claim cleanup (timeout `processing_by` after X minutes)
- Use BullMQ's built-in scheduling instead of daemon.py's sleep loop

**Medium term**: If Mycelia grows beyond single-user or you add the full Processing & Artifacts system, Temporal becomes increasingly attractive. The multi-step artifact creation workflow (fetch transcripts → render template → call LLM → parse response → create artifact → notify user) is a textbook Temporal use case.

**If you proceed**: Start with Phase 0 (proof of concept with one job type). If it feels natural and the overhead is acceptable, continue with the phased migration. The beauty of Temporal is that you can migrate incrementally — old BullMQ jobs and new Temporal workflows can coexist during migration.
