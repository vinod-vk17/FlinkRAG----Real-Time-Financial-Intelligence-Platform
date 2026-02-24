# FlinkRAG — Real-Time Financial Intelligence Platform

A streaming RAG system that delivers real-time, context-aware financial analysis by combining **Apache Flink**, **Kafka**, **Pinecone**, and **Gemini LLM**. Unlike traditional RAG systems that work on static documents, FlinkRAG fetches live stock prices, breaking news, and historical context for every query — and the knowledge base gets smarter with every interaction.

Built at **Stony Brook AI Innovation Institute** | Python 3.11 · FastAPI · Next.js · Apache Flink · Kafka · Pinecone · Sentence-BERT · Gemini 1.5 Flash

---

## Why This Exists

Traditional RAG pulls from a frozen vector index. That's fine for documentation, but in financial services it's a problem — stock prices change every second and news breaks constantly. A user asking *"What's happening with AAPL?"* needs context from right now, not from whenever you last ran your indexing job.

FlinkRAG fixes this by making the entire RAG pipeline a **streaming job**. Every query triggers live data fetching, real-time embedding, and vector search — all running inside Apache Flink with Kafka as the event backbone.

---

## How It Works

```
User asks "How's AAPL doing?"
        |
        v
    [ Next.js ]  -->  [ FastAPI ]  -->  [ Kafka: finance-chat-queries ]
                                                    |
                                                    v
                                            [ Apache Flink ]
                                                    |
                                         Runs RagPipeline UDF:
                                           1. Extract ticker (AAPL)
                                           2. Fetch live price (yfinance)
                                           3. Fetch latest news (NewsAPI)
                                           4. Embed query (Sentence-BERT)
                                           5. Search Pinecone (top-5, cosine)
                                           6. Generate analysis (Gemini 1.5)
                                           7. Upsert insight back to Pinecone  <-- feedback loop
                                                    |
                                                    v
                                        [ Kafka: finance-rag-results ]
                                                    |
                                                    v
                              [ FastAPI polls result ]  -->  [ Next.js renders ]
```

Step 7 is the important one. Every generated insight gets embedded and stored back in Pinecone, so the next query about the same ticker has richer historical context to retrieve from. The system compounds knowledge over time.

---

## Project Structure

```
RAG-FLINK-KAFKA/
├── rag/
│   ├── app.py                 # FastAPI server, async Kafka producer/consumer
│   ├── flink_job.py           # Flink streaming job, consumes from Kafka, runs RAG UDF
│   ├── rag_pipeline.py        # Core RAG logic — registered as Flink ScalarFunction
│   ├── models.py              # Initializes Sentence-BERT, Gemini, Pinecone client
│   ├── ticker_extraction.py   # Extracts stock tickers from natural language
│   ├── fetch_price.py         # Live stock price via yfinance (1-min intervals)
│   ├── fetch_news.py          # Latest news via NewsAPI
│   └── requirements.txt
│
├── rag-fr/rag-frontend/
│   └── src/app/page.tsx       # Next.js chat interface with polling
│
└── README.md
```

---

## Tech Stack

| Layer | Tech | Role |
|-------|------|------|
| Stream Processing | Apache Flink | Runs RAG pipeline as a UDF — fault-tolerant, checkpointed, scalable |
| Message Broker | Apache Kafka | Decouples API from processing, handles backpressure, enables replay |
| Vector DB | Pinecone (Serverless) | Cosine similarity search with metadata filtering by ticker |
| Embeddings | Sentence-BERT (`all-mpnet-base-v2`) | 768-dim sentence embeddings, good speed/quality balance |
| LLM | Google Gemini 1.5 Flash | Low-latency generation for real-time financial analysis |
| API | FastAPI (async) | Async Kafka integration via `aiokafka` |
| Frontend | Next.js 13 + TypeScript | Chat UI with polling-based response retrieval |
| Market Data | yfinance | Intraday stock prices |
| News | NewsAPI | Latest English financial news by ticker |

---

## Setup

**Prerequisites:** Python 3.11, Node.js, Kafka + Flink (local or Docker), API keys for Pinecone, Gemini, and NewsAPI.

```bash
# Clone
git clone https://github.com/YOUR_USERNAME/RAG-FLINK-KAFKA.git
cd RAG-FLINK-KAFKA

# Create Kafka topics
kafka-topics.sh --create --topic finance-chat-queries --bootstrap-server localhost:9092 --partitions 3
kafka-topics.sh --create --topic finance-rag-results --bootstrap-server localhost:9092 --partitions 3

# Backend
cd rag
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
export PINECONE_API_KEY="..." GEMINI_API_KEY="..." NEWS_API_KEY="..."
python flink_job.py                    # Terminal 1: start Flink job
uvicorn app:app --reload --port 8000   # Terminal 2: start API

# Frontend
cd rag-fr/rag-frontend
npm install && npm run dev             # Terminal 3: http://localhost:3000
```

Try asking: *"What's happening with AAPL?"* or *"Give me analysis on TSLA"*

---

## Design Decisions

**Why run RAG inside Flink instead of a regular API?**
Registering the pipeline as a Flink `ScalarFunction` gives us automatic checkpointing, fault recovery, and backpressure for free. If the process crashes mid-query, Flink recovers from the last checkpoint. In a normal API, that query is just lost.

**Why put Kafka between FastAPI and Flink?**
The API never blocks on LLM inference. Kafka absorbs traffic spikes, retains failed messages for replay, and lets us scale API servers and Flink workers independently.

**Why upsert insights back to Pinecone?**
Early queries about a ticker only have news + price context. After 100 queries, the vector store has accumulated rich historical analysis that makes future retrievals more relevant. The system gets better the more you use it.

---

## What I'd Add for Production

- **Guardrails** — NeMo Guardrails for financial compliance and hallucination filtering
- **Better entity extraction** — replace regex with LLM-based NER for ticker recognition
- **Conversation memory** — multi-turn context via session-scoped Pinecone namespaces
- **Observability** — latency tracking, token usage, retrieval quality metrics
- **AWS deployment** — MSK for Kafka, Managed Flink, SageMaker for embedding inference
- **Multi-ticker support** — handle queries like "Compare AAPL vs GOOGL"

---

## License

MIT
