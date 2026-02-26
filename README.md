# OpenAI Status Monitor

A real-time web dashboard that monitors OpenAI service status and incidents. Built with FastAPI and vanilla JavaScript.

## Features

- Live service status monitoring
- Component-level status tracking
- Incident feed with detailed updates
- Real-time updates via WebSocket (local) or polling (Vercel)
- Responsive design
- Fast and lightweight

## Tech Stack

- **Backend**: FastAPI, httpx
- **Frontend**: Vanilla JavaScript, CSS
- **Data Source**: OpenAI Statuspage API
- **Deployment**: Vercel-ready

## Quick Start

### Local Development

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Run the server:
   ```bash
   python app.py
   ```

3. Open your browser:
   ```
   http://localhost:8000
   ```

### Deploy to Vercel

See [DEPLOYMENT.md](DEPLOYMENT.md) for detailed deployment instructions.

Quick deploy:
```bash
npm i -g vercel
vercel
```

## Project Structure

```
.
├── app.py                 # FastAPI backend with WebSocket support
├── status_monitor.py      # Status monitoring utilities
├── requirements.txt       # Python dependencies
├── static/
│   ├── index.html        # Frontend UI
│   ├── app.js            # Client-side logic
│   └── style.css         # Styling
├── vercel.json           # Vercel configuration
└── api/
    └── index.py          # Vercel serverless entry point
```

## API Endpoints

- `GET /` - Serve the dashboard
- `GET /api/status` - Get full status snapshot
- `GET /api/incidents` - Get incidents list
- `GET /api/components` - Get component status
- `WS /ws` - WebSocket for real-time updates (local only)

## How It Works

### Local Mode
- Background task polls OpenAI Statuspage API every 30 seconds
- WebSocket pushes updates to connected clients in real-time
- Efficient caching with change detection

### Vercel Mode
- Serverless functions fetch data on-demand
- Frontend polls every 60 seconds
- No persistent connections or background tasks

## Configuration

The app automatically detects its environment:
- `VERCEL=1` - Runs in serverless mode
- Otherwise - Runs with WebSocket and background polling

## License

MIT

## Acknowledgments

Data provided by [OpenAI Statuspage](https://status.openai.com)
