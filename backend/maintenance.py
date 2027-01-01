"""Compose the Module 10 API with the existing PMS application and lifespan."""
from main import app
from app.routers.work_orders import router

app.include_router(router)
