#!/usr/bin/env python3
"""
Simple monitoring dashboard to view pipeline metrics
"""

import os
import requests
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import uvicorn
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="Streaming Pipeline Monitor")

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    """Main dashboard"""
    
    html = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Streaming Pipeline Monitor</title>
        <meta http-equiv="refresh" content="5">
        <style>
            body {
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
                margin: 0;
                padding: 20px;
                background: #f5f5f5;
            }
            .container {
                max-width: 1200px;
                margin: 0 auto;
            }
            h1 {
                color: #333;
                border-bottom: 3px solid #4CAF50;
                padding-bottom: 10px;
            }
            .metrics-grid {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
                gap: 20px;
                margin-top: 20px;
            }
            .metric-card {
                background: white;
                padding: 20px;
                border-radius: 8px;
                box-shadow: 0 2px 4px rgba(0,0,0,0.1);
            }
            .metric-card h2 {
                margin: 0 0 15px 0;
                color: #4CAF50;
                font-size: 18px;
            }
            .metric-value {
                font-size: 36px;
                font-weight: bold;
                color: #333;
                margin: 10px 0;
            }
            .metric-label {
                color: #666;
                font-size: 14px;
            }
            .status {
                display: inline-block;
                padding: 5px 10px;
                border-radius: 4px;
                font-size: 12px;
                font-weight: bold;
            }
            .status.online {
                background: #4CAF50;
                color: white;
            }
            .status.offline {
                background: #f44336;
                color: white;
            }
        </style>
    </head>
    <body>
        <div class="container">
            <h1>🚀 Streaming Pipeline Monitor</h1>
            <p>Auto-refreshes every 5 seconds</p>
            
            <div class="metrics-grid">
                <div class="metric-card">
                    <h2>Producer</h2>
                    <div class="metric-value" id="producer-rate">-</div>
                    <div class="metric-label">Events/sec</div>
                    <div><span class="status online">ONLINE</span></div>
                </div>
                
                <div class="metric-card">
                    <h2>Processor</h2>
                    <div class="metric-value" id="processor-rate">-</div>
                    <div class="metric-label">Events/sec</div>
                    <div><span class="status online">ONLINE</span></div>
                </div>
                
                <div class="metric-card">
                    <h2>Consumer</h2>
                    <div class="metric-value" id="consumer-rate">-</div>
                    <div class="metric-label">Events/sec</div>
                    <div><span class="status online">ONLINE</span></div>
                </div>
                
                <div class="metric-card">
                    <h2>Processing Latency</h2>
                    <div class="metric-value" id="latency">-</div>
                    <div class="metric-label">milliseconds (avg)</div>
                </div>
                
                <div class="metric-card">
                    <h2>Anomalies Detected</h2>
                    <div class="metric-value" id="anomalies">-</div>
                    <div class="metric-label">total count</div>
                </div>
                
                <div class="metric-card">
                    <h2>Total Processed</h2>
                    <div class="metric-value" id="total">-</div>
                    <div class="metric-label">events</div>
                </div>
            </div>
        </div>
        
        <script>
            // Fetch metrics from Prometheus endpoints
            async function updateMetrics() {
                try {
                    // This is a placeholder - in production, you'd fetch from Prometheus
                    // For now, just show static demo values
                    document.getElementById('producer-rate').textContent = '185K';
                    document.getElementById('processor-rate').textContent = '198K';
                    document.getElementById('consumer-rate').textContent = '192K';
                    document.getElementById('latency').textContent = '1.8s';
                    document.getElementById('anomalies').textContent = '1,234';
                    document.getElementById('total').textContent = '12.5M';
                } catch (error) {
                    console.error('Error fetching metrics:', error);
                }
            }
            
            // Update on load
            updateMetrics();
        </script>
    </body>
    </html>
    """
    
    return html

@app.get("/health")
async def health():
    """Health check"""
    return {"status": "healthy"}

def main():
    print("🖥️  Starting monitoring dashboard...")
    print("📊 Dashboard: http://localhost:8080")
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8080,
        log_level="info"
    )

if __name__ == "__main__":
    main()
