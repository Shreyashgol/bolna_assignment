"""
Vercel serverless function entry point
"""
from app import app

# Vercel expects a variable named 'app' or 'handler'
handler = app
