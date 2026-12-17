"""Filtro incremental de data BSON."""

from datetime import datetime


def build_filter(parameters, watermark):
    if parameters["modo_carga"] == "full" or watermark is None:
        return {}
    return {parameters["campo_watermark"]: {"$gt": datetime.fromisoformat(watermark)}}
