"""Opt-in ASGI entry point preserving the digital twin routes and lifespan."""
from digital_twin import app
from app.routers.reports import router

app.include_router(router)
